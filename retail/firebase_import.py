"""Forward immutable Firebase guest orders to Kafka while the local lab is running."""
import json
import logging
import os
import re
import time
from uuid import UUID

from retail import shop, stream

PAGE = 50


def event_for(doc):
    key = doc["name"].rsplit("/", 1)[1]
    if str(UUID(key)) != key or UUID(key).version != 4:
        raise ValueError("Invalid Firestore order ID")
    fields = doc["fields"]
    sku = fields["sku"]["stringValue"]
    quantity = int(fields["quantity"]["integerValue"])
    city = fields["city"]["stringValue"]
    if city not in shop.CITIES or not 1 <= quantity <= 10:
        raise ValueError("Invalid guest checkout")
    item = shop.CATALOG[sku]
    # Preserve purchase time even when this machine has been off for days.
    return dict(version=1, order_id=key, city=city, customer="Guest", sku=sku,
                product=item["name"], quantity=quantity, unit_paise=item["paise"],
                amount_paise=quantity * item["paise"], source="paperlane",
                ordered_at=fields["placedAt"]["timestampValue"])


def read_page(session, project, cursor):
    query = {"from": [{"collectionId": "guestOrders"}], "limit": PAGE,
             "orderBy": [{"field": {"fieldPath": field}, "direction": "ASCENDING"}
                         for field in ("placedAt", "__name__")]}
    if cursor:
        query["startAt"] = {"before": False, "values": [
            {"timestampValue": cursor[0]}, {"referenceValue": cursor[1]}]}
    url = (f"https://firestore.googleapis.com/v1/projects/{project}"
           "/databases/(default)/documents:runQuery")
    response = session.post(url, json={"structuredQuery": query}, timeout=25)
    response.raise_for_status()
    return [row["document"] for row in response.json() if "document" in row]


def forward(session, project, producer):
    with shop.db() as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS firebase_progress(
                     project TEXT PRIMARY KEY, stamp TEXT, path TEXT)""")
        cursor = conn.execute("SELECT stamp,path FROM firebase_progress WHERE project=?",
                              (project,)).fetchone()
    docs = read_page(session, project, cursor)
    for doc in docs:
        event = event_for(doc)
        key = event["order_id"]
        ack = producer.send(stream.TOPIC, key=key.encode(),
                            value=json.dumps(event).encode()).get(timeout=30)
        # Only checkpoint after the broker acknowledges. A crash between these
        # steps can replay an ID. The register and warehouse deduplicate by ID.
        with shop.db() as conn:
            conn.execute("INSERT OR REPLACE INTO firebase_progress VALUES(?,?,?)",
                         (project, event["ordered_at"], doc["name"]))
        logging.info("Guest %s delivered to partition %s offset %s",
                     key[:8], ack.partition, ack.offset)
    return len(docs)


def main():
    import requests
    from kafka import KafkaProducer

    project = os.environ["PAPERLANE_PROJECT"]
    if not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project):
        raise ValueError("Invalid Firebase project ID")
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("kafka").setLevel(logging.WARNING)
    stream.create_topic()
    producer = KafkaProducer(bootstrap_servers=stream.BROKER, acks="all",
                             retries=3, max_in_flight_requests_per_connection=1)
    delay = 30
    try:
        with requests.Session() as session:
            logging.info("Checking %s for guest orders", project)
            while True:
                try:
                    count = forward(session, project, producer)
                    delay = 30
                    if count < PAGE:
                        time.sleep(delay)
                except Exception:
                    logging.exception("Import interrupted. Retrying in %s seconds.", delay)
                    time.sleep(delay)
                    delay = min(delay * 2, 900)
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
