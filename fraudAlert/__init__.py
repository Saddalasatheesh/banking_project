import os
import json
import logging
from datetime import datetime, timedelta
from math import radians, cos, sin, asin, sqrt

import azure.functions as func
from azure.cosmos import CosmosClient, PartitionKey
from azure.servicebus import ServiceBusClient, ServiceBusMessage

# Config (from app settings or .env)
COSMOS_ENDPOINT = os.environ.get("COSMOS_ENDPOINT")
COSMOS_KEY = os.environ.get("COSMOS_KEY")
COSMOS_DB = os.environ.get("COSMOS_DB", "OperationalDataStore")
ALERTS_CONTAINER = os.environ.get("ALERTS_CONTAINER", "FraudAlerts")
TXNS_CONTAINER = os.environ.get("TXNS_CONTAINER", "ATMTransactions")  # fallback
ACCOUNTS_CONTAINER = os.environ.get("ACCOUNTS_CONTAINER", "AccountProfile")

SERVICEBUS_CONNSTR = os.environ.get("SERVICEBUS_CONNSTR")
SERVICEBUS_QUEUE = os.environ.get("SERVICEBUS_QUEUE", "fraud-notifications")

# thresholds (configurable via Function App settings)
HIGH_VALUE_THRESHOLD = float(os.environ.get("HIGH_VALUE_THRESHOLD", "50000"))  # amount in cents/units
RAPID_WINDOW_MIN = int(os.environ.get("RAPID_WINDOW_MIN", "5"))  # minutes
RAPID_MIN_TX = int(os.environ.get("RAPID_MIN_TX", "3"))
ODD_HOUR_START = int(os.environ.get("ODD_HOUR_START", "0"))   # e.g., 0
ODD_HOUR_END = int(os.environ.get("ODD_HOUR_END", "5"))      # e.g., 5

# init clients lazily
_cosmos_client = None
_servicebus_client = None

def get_cosmos_client():
    global _cosmos_client
    if _cosmos_client is None:
        _cosmos_client = CosmosClient(COSMOS_ENDPOINT, COSMOS_KEY)
    return _cosmos_client

def get_servicebus_client():
    global _servicebus_client
    if _servicebus_client is None:
        _servicebus_client = ServiceBusClient.from_connection_string(SERVICEBUS_CONNSTR, logging_enable=False)
    return _servicebus_client

def haversine(lat1, lon1, lat2, lon2):
    # returns kilometers between two lat/lon points
    try:
        lon1, lat1, lon2, lat2 = map(float, [lon1, lat1, lon2, lat2])
    except Exception:
        return None
    lon1, lat1, lon2, lat2 = map(radians, [lon1, lat1, lon2, lat2])
    dlon = lon2 - lon1
    dlat = lat2 - lat1
    a = sin(dlat/2)**2 + cos(lat1) * cos(lat2) * sin(dlon/2)**2
    c = 2 * asin(sqrt(a))
    km = 6371 * c
    return km

def publish_servicebus_alert(alert_doc):
    sb = get_servicebus_client()
    with sb:
        sender = sb.get_queue_sender(queue_name=SERVICEBUS_QUEUE)
        with sender:
            msg = ServiceBusMessage(json.dumps(alert_doc))
            sender.send_messages(msg)

def upsert_alert_to_cosmos(alert_doc):
    client = get_cosmos_client()
    db = client.get_database_client(COSMOS_DB)
    cont = db.get_container_client(ALERTS_CONTAINER)
    cont.upsert_item(alert_doc)

def recent_withdrawals_for_account(account_num, container_client, window_minutes=RAPID_WINDOW_MIN):
    # fetch recent ATM_WITHDRAWAL transactions for account within window
    now = datetime.utcnow()
    since = (now - timedelta(minutes=window_minutes)).isoformat()
    # this query assumes the TransactionTime field exists and is stored as ISO string
    q = (
        "SELECT c.TransactionID, c.TransactionAmount, c.TransactionTime, c.DeviceID, c.GeoLocation "
        "FROM c WHERE c.AccountNumber = @acct AND c.transaction_type = 'ATM_WITHDRAWAL' AND c.TransactionTime >= @since"
    )
    params = [
        {"name":"@acct", "value": account_num},
        {"name":"@since", "value": since}
    ]
    items = list(container_client.query_items(query=q, parameters=params, enable_cross_partition_query=True))
    return items

def get_last_device_for_account(account_num, accounts_container_client):
    # try to get stored device id in AccountProfile doc
    try:
        q = "SELECT c.LastDeviceID FROM c WHERE c.AccountNumber = @acct OR c.CustomerID = @acct"
        params = [{"name":"@acct","value":account_num}]
        rows = list(accounts_container_client.query_items(query=q, parameters=params, enable_cross_partition_query=True))
        if rows:
            return rows[0].get("LastDeviceID")
    except Exception:
        return None

def create_alert_doc(txn, reason_list):
    alert_id = f"alert-{txn.get('TransactionID')}-{int(datetime.utcnow().timestamp())}"
    return {
        "id": alert_id,
        "AlertType": "SUSPICIOUS_TRANSACTION",
        "TransactionID": txn.get("TransactionID"),
        "AccountNumber": txn.get("AccountNumber"),
        "CustomerID": txn.get("CustomerID"),
        "Timestamp": txn.get("TransactionTime"),
        "TransactionDetails": txn,
        "Reasons": reason_list,
        "CreatedAt": datetime.utcnow().isoformat()
    }

def is_odd_time(txn_time_iso):
    try:
        t = datetime.fromisoformat(txn_time_iso.replace("Z",""))
    except Exception:
        return False
    hour = t.hour
    return (ODD_HOUR_START <= hour <= ODD_HOUR_END)

def parse_geo(geo_str):
    # expects "lat,lon" or "lat|lon" or "lat, lon"
    if not geo_str:
        return None, None
    for sep in [",", "|", " "]:
        if sep in geo_str:
            parts = [p.strip() for p in geo_str.split(sep) if p.strip()]
            if len(parts) >= 2:
                return parts[0], parts[1]
    return None, None

def main(event: func.EventGridEvent):
    logging.basicConfig(level=logging.INFO)
    logging.info("Event Grid trigger processed an event.")
    try:
        payload = event.get_json()
    except Exception as ex:
        logging.exception("Failed to parse event payload")
        return

    # The incoming payload structure depends on how you publish it.
    # We accept either the transaction doc itself or a wrapper: {"data": {...}}
    txn = payload.get("data") if payload.get("data") else payload

    # basic required fields check
    txid = txn.get("TransactionID") or txn.get("TxnID") or txn.get("EventID")
    if not txid:
        logging.warning("Event missing TransactionID; skipping.")
        return

    # Dedupe: check if we already created an alert for this TXN (quick check)
    client = get_cosmos_client()
    db = client.get_database_client(COSMOS_DB)
    alerts_container = db.get_container_client(ALERTS_CONTAINER)

    # If an alert already exists for same TransactionID, skip alert creation.
    qexists = "SELECT TOP 1 * FROM c WHERE c.TransactionID = @txid"
    exists = list(alerts_container.query_items(query=qexists, parameters=[{"name":"@txid","value":txid}], enable_cross_partition_query=True))
    if exists:
        logging.info(f"Alert already exists for TransactionID={txid}; skipping duplicate alert.")
        return

    reasons = []

    # 1) High value
    amt = txn.get("TransactionAmount") or txn.get("Amount") or 0
    try:
        amt_val = float(amt)
    except Exception:
        amt_val = 0.0
    if abs(amt_val) >= HIGH_VALUE_THRESHOLD:
        reasons.append(f"HIGH_VALUE: {amt_val}")

    # 2) Rapid withdrawals (requires looking up recent withdrawals)
    acct = txn.get("AccountNumber") or txn.get("AccountNo") or txn.get("CustomerID")
    try:
        txns_cont = db.get_container_client(txn.get("source_container") or TXNS_CONTAINER)
        recent = recent_withdrawals_for_account(acct, txns_cont, window_minutes=RAPID_WINDOW_MIN)
        if len(recent) + 1 >= RAPID_MIN_TX:
            reasons.append(f"RAPID_WITHDRAWALS: {len(recent)+1} in {RAPID_WINDOW_MIN} minutes")
    except Exception as e:
        logging.warning("Could not evaluate rapid withdrawals: %s", e)

    # 3) Device change
    try:
        accounts_cont = db.get_container_client(ACCOUNTS_CONTAINER)
        last_dev = get_last_device_for_account(acct, accounts_cont)
        devid = txn.get("DeviceID")
        if last_dev and devid and (devid != last_dev):
            reasons.append(f"DEVICE_CHANGE: last={last_dev} current={devid}")
    except Exception as e:
        logging.warning("Could not evaluate device change: %s", e)

    # 4) Unusual geography
    try:
        geo = txn.get("GeoLocation") or txn.get("Location") or txn.get("Geo")
        lat, lon = parse_geo(geo)
        if lat and lon:
            # sample heuristic: compare with last N locations in last 24 hours
            qloc = ("SELECT c.GeoLocation FROM c WHERE (c.AccountNumber = @acct OR c.CustomerID = @acct) "
                    "AND c.TransactionTime >= @since")
            since24 = (datetime.utcnow() - timedelta(hours=24)).isoformat()
            prev = list(txns_cont.query_items(query=qloc, parameters=[{"name":"@acct","value":acct},{"name":"@since","value":since24}], enable_cross_partition_query=True))
            unusual = False
            for r in prev:
                pgeo = r.get("GeoLocation")
                plat, plon = parse_geo(pgeo)
                if plat and plon:
                    dist = haversine(lat, lon, plat, plon)
                    # if distance is > 500 km then unusual (configurable)
                    if dist and dist > 500:
                        unusual = True
                        break
            if unusual:
                reasons.append("UNUSUAL_GEO")
    except Exception as e:
        logging.warning("Could not evaluate geo anomaly: %s", e)

    # 5) Odd time
    try:
        t_str = txn.get("TransactionTime")
        if t_str and is_odd_time(t_str):
            reasons.append("ODD_HOUR_TXN")
    except Exception as e:
        logging.warning("Could not evaluate odd time: %s", e)

    # If any reasons found create alert, persist and notify
    if reasons:
        alert_doc = create_alert_doc(txn, reasons)
        try:
            upsert_alert_to_cosmos(alert_doc)
            logging.info("Inserted alert into Cosmos DB: %s", alert_doc["id"])
        except Exception as e:
            logging.exception("Failed to write alert to Cosmos DB: %s", e)

        # Send to Service Bus
        try:
            publish_servicebus_alert(alert_doc)
            logging.info("Published alert to Service Bus queue.")
        except Exception as e:
            logging.exception("Failed to publish to Service Bus: %s", e)

    else:
        logging.info("Transaction %s passed all rules.", txid)
