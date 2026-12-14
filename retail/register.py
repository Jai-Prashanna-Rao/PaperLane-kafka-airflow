"""Continuous Kafka consumer for the storefront register and optional Google Sheet."""
import logging
import os
import time

from kafka import KafkaConsumer

from retail import sheets, shop, stream


def main():
    logging.basicConfig(level=logging.INFO)
    stream.create_topic()
    consumer = KafkaConsumer(stream.TOPIC, bootstrap_servers=stream.BROKER,
                             group_id="paperlane-live-register-v1",
                             auto_offset_reset="earliest", enable_auto_commit=False)
    destination = os.environ.get("PAPERLANE_SHEET_ID")
    sheet = None
    next_sync = 0
    try:
        while True:
            records = consumer.poll(timeout_ms=1000, max_records=200)
            if records:
                with shop.db() as conn:
                    for partition_records in records.values():
                        for msg in partition_records:
                            shop.record(conn, msg.value, msg.partition, msg.offset)
                consumer.commit()
            if destination and time.monotonic() >= next_sync:
                try:
                    if sheet is None:
                        sheet = sheets.GoogleSheet(destination)
                    sheets.flush(sheet)
                    next_sync = time.monotonic() + 3
                except Exception as exc:
                    # Keep collecting locally during an outage or an authorization failure.
                    logging.warning("Google Sheets sync failed (%s). Retrying in 30 seconds.", type(exc).__name__)
                    next_sync = time.monotonic() + 30
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
