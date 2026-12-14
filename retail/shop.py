"""Paperlane catalogue, checkout receipts, and the live register."""
import json
import sqlite3
from contextlib import closing, contextmanager
from datetime import datetime, timezone

from retail import warehouse

CATALOG = {
    "field": {"name": "Field Notes", "format": "A6 · Dot grid", "paise": 14900},
    "studio": {"name": "Studio Sketchbook", "format": "A5 · Plain", "paise": 24900},
    "week": {"name": "Week Planner", "format": "A5 · Weekly", "paise": 19900},
}
CITIES = ("Chennai", "Bengaluru", "Pune", "Hyderabad")
HEADERS = ["Order ID", "Customer", "Product", "Quantity", "City", "Amount (INR)",
           "Status", "Order time (UTC)", "Partition", "Offset"]


class CheckoutConflict(ValueError):
    pass


@contextmanager
def db():
    warehouse.ROOT.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(warehouse.ROOT / "paperlane.db", timeout=15)) as conn:
        conn.row_factory = sqlite3.Row
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS requests (id TEXT PRIMARY KEY, event TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS orders (
                id INTEGER PRIMARY KEY, order_id TEXT UNIQUE NOT NULL, customer TEXT,
                product TEXT, quantity INTEGER, city TEXT, amount_paise INTEGER,
                ordered_at TEXT, partition_id INTEGER, kafka_offset INTEGER);
            CREATE TABLE IF NOT EXISTS sheet_progress (
                destination TEXT PRIMARY KEY, last_id INTEGER NOT NULL);
        """)
        with conn:
            yield conn


def reserve(key, customer, sku, quantity, city):
    """Persist the original timestamp and price so an HTTP retry can reuse the event."""
    item = CATALOG[sku]
    with db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        previous = conn.execute("SELECT event FROM requests WHERE id=?", (key,)).fetchone()
        if previous:
            event = json.loads(previous["event"])
            if (event["customer"], event["sku"], event["quantity"], event["city"]) != (
                    customer, sku, quantity, city):
                raise CheckoutConflict("This checkout ID was used with different details.")
            return event
        event = dict(version=1, order_id=key, city=city, customer=customer, sku=sku,
                     product=item["name"], quantity=quantity, unit_paise=item["paise"],
                     amount_paise=item["paise"] * quantity, source="paperlane",
                     ordered_at=datetime.now(timezone.utc).isoformat())
        conn.execute("INSERT INTO requests VALUES (?,?)", (key, json.dumps(event)))
        return event


def record(conn, payload, partition, offset):
    try:
        event = json.loads(payload or b"null")
        if not isinstance(event, dict) or event.get("source") != "paperlane":
            return
        key, stamp, city, paise = warehouse.decode(payload)
    except (ValueError, RecursionError):
        return  # The analytics DAG preserves the raw record and its rejection reason.
    conn.execute("""INSERT INTO orders(order_id, customer, product, quantity, city, amount_paise,
                      ordered_at, partition_id, kafka_offset) VALUES(?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(order_id) DO NOTHING""",
                 (key, event["customer"], event["product"], event["quantity"], city, paise,
                  stamp, partition, offset))


def sheet_values(row):
    return [row["order_id"], row["customer"], row["product"], row["quantity"], row["city"],
            row["amount_paise"] / 100, "PLACED", row["ordered_at"], row["partition_id"],
            row["kafka_offset"]]
