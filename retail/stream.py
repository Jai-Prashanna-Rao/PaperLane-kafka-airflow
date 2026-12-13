"""Kafka I/O for a single, append-only orders topic."""
import json
import os
import time
from datetime import datetime, timezone
from uuid import uuid4

from retail.warehouse import database, land

BROKER = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = "orders.v1"


def create_topic():
    from kafka.admin import KafkaAdminClient, NewTopic
    from kafka.errors import TopicAlreadyExistsError

    admin = KafkaAdminClient(bootstrap_servers=BROKER)
    try:
        admin.create_topics([NewTopic(TOPIC, num_partitions=3, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def order(key, city, paise, timestamp="2026-04-15T10:00:00+05:30"):
    return dict(version=1, order_id=key, city=city, amount_paise=paise, ordered_at=timestamp)


def samples():
    first = order("demo-1", "Chennai", 125000)
    return [first, order("demo-2", "Bengaluru", 75050),
            order("demo-3", "Chennai", 49950), first,
            order("bad-1", "Pune", -100), b"{bad json"]


def produce(count=None, delay=0):
    from kafka import KafkaProducer

    create_topic()
    producer = KafkaProducer(bootstrap_servers=BROKER, acks="all", retries=3,
                             max_in_flight_requests_per_connection=1)
    try:
        if count is None:
            events = samples()
        else:
            cities = ["Chennai", "Bengaluru", "Pune", "Hyderabad"]
            events = (order(uuid4().hex, cities[i % 4], 10000 + 125 * i,
                            datetime.now(timezone.utc).isoformat()) for i in range(count))
        for event in events:
            if isinstance(event, bytes):
                key, payload = b"malformed", event
            else:
                key, payload = event["order_id"].encode(), json.dumps(event).encode()
            ack = producer.send(TOPIC, key=key, value=payload).get(timeout=30)
            print(f"{ack.topic} partition={ack.partition} offset={ack.offset}", flush=True)
            if delay:
                time.sleep(delay)
    finally:
        producer.close(timeout=10)


def ingest(limit=1000):
    from kafka import KafkaConsumer, TopicPartition

    create_topic()
    consumer = KafkaConsumer(bootstrap_servers=BROKER, group_id=None,
                             enable_auto_commit=False, auto_offset_reset="none",
                             request_timeout_ms=30000)
    try:
        partitions = consumer.partitions_for_topic(TOPIC)
        if not partitions:
            raise RuntimeError("No Kafka partitions available")
        parts = [TopicPartition(TOPIC, p) for p in sorted(partitions)]
        consumer.assign(parts)
        low, high = consumer.beginning_offsets(parts), consumer.end_offsets(parts)
        with database() as db:
            saved = dict(db.execute(
                "SELECT partition_id,max(kafka_offset)+1 FROM bronze GROUP BY partition_id"
            ))
        if saved.keys() - partitions:
            raise RuntimeError("Previously recorded partitions are missing")
        targets = {}
        for part in parts:
            start = saved.get(part.partition, 0)
            if not low[part] <= start <= high[part]:
                raise RuntimeError(f"Missing history on {part}: checkpoint {start}, "
                                   f"available [{low[part]}, {high[part]}]")
            consumer.seek(part, start)
            targets[part] = min(start + limit, high[part])
        batch = []
        deadline = time.monotonic() + 45
        while any(consumer.position(p) < targets[p] for p in parts):
            if time.monotonic() > deadline:
                raise TimeoutError("Kafka snapshot timed out. No checkpoint advanced.")
            for part, messages in consumer.poll(timeout_ms=1000, max_records=limit).items():
                batch.extend((part.partition, m.offset, m.value) for m in messages
                             if m.offset < targets[part])
        return land(batch)
    finally:
        consumer.close()
