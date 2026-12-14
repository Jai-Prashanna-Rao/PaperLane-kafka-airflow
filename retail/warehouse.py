"""Small, single-writer warehouse. Amounts are always integer paise."""
import csv
import json
import os
import re
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.getenv("RETAIL_DIR", "output"))
SCHEMA = """
CREATE TABLE IF NOT EXISTS bronze (
    partition_id INTEGER, kafka_offset INTEGER, payload BLOB,
    status TEXT DEFAULT 'pending', reason TEXT,
    PRIMARY KEY (partition_id, kafka_offset)
);
CREATE TABLE IF NOT EXISTS silver (
    order_id TEXT PRIMARY KEY, ordered_at TEXT, city TEXT,
    amount_paise INTEGER, partition_id INTEGER, kafka_offset INTEGER
);
CREATE TABLE IF NOT EXISTS gold (
    day_utc TEXT, city TEXT, orders INTEGER, revenue_paise INTEGER,
    PRIMARY KEY (day_utc, city)
);
CREATE VIEW IF NOT EXISTS quarantine AS
    SELECT * FROM bronze WHERE status='rejected';
"""


@contextmanager
def database():
    ROOT.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(ROOT / "orders.db", timeout=30)
    try:
        db.executescript(SCHEMA)
        with db:
            yield db
    finally:
        db.close()


def land(records):
    """Kafka offsets and bytes become durable in the same transaction."""
    with database() as db:
        db.executemany(
            """INSERT INTO bronze(partition_id,kafka_offset,payload)
               VALUES(?,?,?) ON CONFLICT(partition_id,kafka_offset) DO NOTHING""",
            records,
        )
        return db.total_changes


def checkout_fields(event):
    if event.get("source") != "paperlane":
        return None
    customer, sku, product = (event.get(k) for k in ("customer", "sku", "product"))
    quantity, unit = event.get("quantity"), event.get("unit_paise")
    if (not isinstance(customer, str) or not re.fullmatch(r"[A-Za-z][A-Za-z .'-]{0,49}", customer)
            or not isinstance(product, str) or not 1 <= len(product.strip()) <= 80
            or not isinstance(sku, str) or not re.fullmatch(r"[a-z0-9-]{1,40}", sku)
            or type(quantity) is not int or not 1 <= quantity <= 10
            or type(unit) is not int or unit < 1 or quantity * unit != event.get("amount_paise")):
        raise ValueError("invalid stationery order details")
    return customer, sku, product, quantity, unit


def decode(payload):
    if payload is None:
        raise ValueError("empty payload")
    try:
        event = json.loads(payload.decode("utf-8"))
    except (ValueError, RecursionError):
        raise ValueError("invalid JSON") from None
    if not isinstance(event, dict) or type(event.get("version")) is not int or event["version"] != 1:
        raise ValueError("unsupported event version")
    order = event.get("order_id")
    if not isinstance(order, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", order):
        raise ValueError("invalid order_id")
    city = event.get("city")
    if not isinstance(city, str) or not re.fullmatch(r"[A-Za-z][A-Za-z ]{0,49}", city):
        raise ValueError("invalid city")
    amount = event.get("amount_paise")
    if type(amount) is not int or not 0 < amount <= 100_000_000:
        raise ValueError("invalid amount_paise")
    checkout_fields(event)
    try:
        stamp = datetime.fromisoformat(event["ordered_at"])
        if stamp.tzinfo is None:
            raise ValueError
        utc = stamp.astimezone(timezone.utc).isoformat()
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("invalid ordered_at") from None
    return order, utc, " ".join(city.title().split()), amount


def transform():
    counts = {"accepted": 0, "duplicate": 0, "rejected": 0}
    with database() as db:
        db.execute("BEGIN IMMEDIATE")
        pending = db.execute(
            """SELECT partition_id,kafka_offset,payload FROM bronze
               WHERE status='pending' ORDER BY partition_id,kafka_offset"""
        ).fetchall()
        for part, offset, payload in pending:
            reason = None
            try:
                row = decode(payload)
                existing = db.execute(
                    "SELECT order_id,ordered_at,city,amount_paise FROM silver WHERE order_id=?",
                    (row[0],),
                ).fetchone()
                if existing is None:
                    db.execute("INSERT INTO silver VALUES (?,?,?,?,?,?)", (*row, part, offset))
                    status = "accepted"
                elif existing == row:
                    original = db.execute(
                        """SELECT b.payload FROM silver s JOIN bronze b USING(partition_id,kafka_offset)
                           WHERE s.order_id=?""", (row[0],)
                    ).fetchone()[0]
                    if checkout_fields(json.loads(original)) != checkout_fields(json.loads(payload)):
                        raise ValueError("conflicting order_id")
                    status = "duplicate"
                else:
                    raise ValueError("conflicting order_id")
            except ValueError as exc:
                status, reason = "rejected", str(exc)
            counts[status] += 1
            db.execute(
                "UPDATE bronze SET status=?,reason=? WHERE partition_id=? AND kafka_offset=?",
                (status, reason, part, offset),
            )
    return counts


def aggregate():
    with database() as db:
        db.execute("DELETE FROM gold")
        db.execute("""INSERT INTO gold
                      SELECT substr(ordered_at,1,10), city, count(*), sum(amount_paise)
                      FROM silver GROUP BY 1,2""")
        return db.execute("SELECT count(*) FROM gold").fetchone()[0]


def check():
    with database() as db:
        counts = dict(db.execute("SELECT status,count(*) FROM bronze GROUP BY status"))
        rows, total = db.execute("SELECT count(*),coalesce(sum(amount_paise),0) FROM silver").fetchone()
        if counts.get("pending") or counts.get("accepted", 0) != rows:
            raise RuntimeError("Unprocessed events or inconsistent accepted count")
        expected = db.execute("""
            SELECT date(ordered_at),city,count(*),sum(amount_paise)
            FROM silver GROUP BY 1,2 ORDER BY 1,2
        """).fetchall()
        if expected != db.execute("SELECT * FROM gold ORDER BY 1,2").fetchall():
            raise RuntimeError("Gold city/day totals disagree with silver")
        return {"received": sum(counts.values()), "orders": rows,
                "revenue_paise": total, "duplicates": counts.get("duplicate", 0),
                "rejected": counts.get("rejected", 0)}


def publish(s3=None):
    path = ROOT / "daily_sales.csv"
    with database() as db, path.with_suffix(".tmp").open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["day_utc", "city", "orders", "revenue_inr"])
        for day, city, orders, paise in db.execute("SELECT * FROM gold ORDER BY 1,2"):
            writer.writerow([day, city, orders, f"{paise // 100}.{paise % 100:02}"])
    path.with_suffix(".tmp").replace(path)
    bucket = os.getenv("S3_BUCKET")
    if bucket:
        if s3 is None:
            import boto3
            s3 = boto3.client("s3")
        key = "retail/gold/daily_sales.csv"
        s3.put_object(Bucket=bucket, Key=key, Body=path.read_bytes(), ContentType="text/csv")
        return f"s3://{bucket}/{key}"
    return str(path)
