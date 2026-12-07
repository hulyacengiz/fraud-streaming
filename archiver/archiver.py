"""Phase 6 — Raw event archiver (Consumer Group B).

Reads the same Kafka topic as Spark, but in its own consumer group ("group-b-archiver"), so it gets
its own copy of every message and keeps its own offsets. It stores each raw event unchanged in the
PostgreSQL table "raw_events" — an audit trail that is independent of the ML pipeline.

Delivery guarantee:
  - offsets are committed to Kafka only AFTER the rows are committed to PostgreSQL (at-least-once)
  - (kafka_partition, kafka_offset) is UNIQUE in raw_events and inserts use ON CONFLICT DO NOTHING,
    so a message that is delivered twice is stored once  ->  effectively exactly-once storage

Runs as the "archiver" service:  docker compose up -d archiver
"""
import json
import os
import signal
import sys
import time
from datetime import datetime

import psycopg
from confluent_kafka import Consumer, KafkaException

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092,localhost:29093,localhost:29094")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")
GROUP_ID = os.getenv("ARCHIVER_GROUP_ID", "group-b-archiver")
PG_DSN = os.getenv("PG_DSN", "postgresql://fraud:fraud@localhost:5433/fraud")
BATCH_SIZE = int(os.getenv("ARCHIVER_BATCH_SIZE", "500"))

INSERT_SQL = """
    INSERT INTO raw_events (tx_id, event_time, payload, kafka_partition, kafka_offset)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
"""


def to_row(msg):
    """Kafka message -> raw_events row, or None if the message is not valid JSON."""
    try:
        payload = json.loads(msg.value())
    except (TypeError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    event_time = None
    if isinstance(payload.get("event_time"), str):
        try:
            event_time = datetime.fromisoformat(payload["event_time"].replace("Z", "+00:00"))
        except ValueError:
            pass
    tx_id = payload.get("tx_id") or (msg.key().decode() if msg.key() else "unknown")
    return (tx_id, event_time, json.dumps(payload), msg.partition(), msg.offset())


def store(conn, rows) -> int:
    """Insert rows in one transaction; returns how many were new (duplicates are skipped)."""
    with conn.cursor() as cur:
        cur.executemany(INSERT_SQL, rows)
        inserted = cur.rowcount
    conn.commit()
    return inserted


def connect_postgres(retries: int = 30):
    for attempt in range(1, retries + 1):
        try:
            return psycopg.connect(PG_DSN)
        except psycopg.OperationalError as e:
            print(f"PostgreSQL not ready ({attempt}/{retries}): {e}".strip())
            time.sleep(2)
    sys.exit("Could not connect to PostgreSQL")


def main() -> None:
    running = {"flag": True}
    for sig in (signal.SIGINT, signal.SIGTERM):           # Ctrl+C or 'docker stop'
        signal.signal(sig, lambda *_: running.update(flag=False))

    conn = connect_postgres()
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "client.id": "archiver",
        "auto.offset.reset": "earliest",                  # a new group starts from the first message
        "enable.auto.commit": False,                      # we commit manually after the DB write
    })
    consumer.subscribe([KAFKA_TOPIC],
                       on_assign=lambda c, parts: print("Assigned partitions:",
                                                        sorted(p.partition for p in parts)))
    print(f"Archiver started: topic '{KAFKA_TOPIC}', group '{GROUP_ID}', {KAFKA_BOOTSTRAP} -> raw_events")

    total = 0
    try:
        while running["flag"]:
            msgs = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            if not msgs:
                continue
            rows, skipped = [], 0
            for m in msgs:
                if m.error():
                    print(f"Kafka error: {m.error()}")
                    continue
                row = to_row(m)
                if row is None:
                    skipped += 1
                else:
                    rows.append(row)
            inserted = store(conn, rows) if rows else 0
            consumer.commit(asynchronous=False)           # only after PostgreSQL commit
            total += inserted
            print(f"archived {inserted:>4} new | {len(rows) - inserted} duplicates | {skipped} invalid "
                  f"| total {total:,}")
    except KafkaException as e:
        print(f"Kafka exception: {e}")
    finally:
        consumer.close()                                  # leaves the group cleanly
        conn.close()
        print(f"Archiver stopped. Archived {total:,} events in this run.")


if __name__ == "__main__":
    main()
