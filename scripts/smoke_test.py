"""Phase 1 smoke test: connects to the Kafka cluster from the host, sends messages and reads them back.

Usage:
    pip install -r requirements.txt
    python scripts/smoke_test.py
"""
import json
import os
import sys
import time
import uuid

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092,localhost:29093,localhost:29094")
TOPIC = "events"
N_MESSAGES = 9


def check_cluster() -> None:
    # Lists the brokers and, for each partition of "events", its leader, replicas and in-sync replicas
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    md = admin.list_topics(timeout=10)
    print(f"Brokers: {len(md.brokers)}  ->  {sorted(b.id for b in md.brokers.values())}")
    if TOPIC not in md.topics:
        sys.exit(f"ERROR: topic '{TOPIC}' does not exist. Check 'docker compose logs kafka-init'.")
    for pid, p in sorted(md.topics[TOPIC].partitions.items()):
        print(f"  P{pid}: leader={p.leader}  replicas={p.replicas}  isr={p.isrs}")


def produce(run_id: str) -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    for i in range(N_MESSAGES):
        msg = {"run_id": run_id, "seq": i, "Amount": round(10 + i * 3.5, 2)}
        producer.produce(TOPIC, key=str(i), value=json.dumps(msg))
    producer.flush(10)
    print(f"{N_MESSAGES} messages sent (run_id={run_id})")


def consume(run_id: str) -> None:
    # A fresh consumer group per run, reading from the beginning, so the test messages are read back
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"smoke-test-{run_id}",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])
    seen, deadline = {}, time.time() + 30
    while len(seen) < N_MESSAGES and time.time() < deadline:
        m = consumer.poll(1.0)
        if m is None or m.error():
            continue
        body = json.loads(m.value())
        if body.get("run_id") == run_id:
            seen[body["seq"]] = m.partition()
    consumer.close()

    parts = sorted(set(seen.values()))
    print(f"{len(seen)}/{N_MESSAGES} messages read back, partitions used: {parts}")
    if len(seen) != N_MESSAGES:
        sys.exit("ERROR: not all messages could be read back.")
    print("OK — Phase 1 complete.")


if __name__ == "__main__":
    rid = uuid.uuid4().hex[:8]
    check_cluster()
    produce(rid)
    consume(rid)
