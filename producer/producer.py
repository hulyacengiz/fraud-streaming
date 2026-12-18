"""Phase 3 — Transaction producer.

Reads data/splits/stream.csv row by row and publishes each row to the Kafka topic "events"
as a JSON message, simulating card transactions arriving in real time.

Message format (one transaction):
    key   : "tx-000123"                       (transaction id -> decides the partition)
    value : {"tx_id": "tx-000123",
             "event_time": "2026-12-08T10:15:30.123Z",   # when the event was produced (UTC)
             "Time": 132929.0, "V1": ..., "V28": ..., "Amount": 12.5,
             "Class": 0}                                  # true label, used only for live evaluation

Usage (on the host, with the virtual environment active):
    python producer/producer.py                      # 5 messages/second, whole file
    python producer/producer.py --rate 20            # faster
    python producer/producer.py --limit 100          # stop after 100 messages
    python producer/producer.py --start 50000        # skip the first 50,000 rows
    python producer/producer.py --dry-run --limit 3  # print messages, do not send
"""
import argparse
import csv
import json
import os
import signal
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CSV = ROOT / "data" / "splits" / "stream.csv"
DEFAULT_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092,localhost:29093,localhost:29094")
DEFAULT_TOPIC = os.getenv("KAFKA_TOPIC", "events")
LOG_EVERY = 100


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Stream credit card transactions to Kafka.")
    p.add_argument("--csv", type=Path, default=DEFAULT_CSV, help="input CSV file")
    p.add_argument("--bootstrap", default=DEFAULT_BOOTSTRAP, help="Kafka bootstrap servers")
    p.add_argument("--topic", default=DEFAULT_TOPIC, help="Kafka topic")
    p.add_argument("--rate", type=float, default=5.0, help="messages per second (default: 5)")
    p.add_argument("--start", type=int, default=0, help="number of rows to skip")
    p.add_argument("--limit", type=int, default=0, help="max messages to send (0 = all)")
    p.add_argument("--dry-run", action="store_true", help="print messages instead of sending")
    return p.parse_args()


def to_message(row: dict, row_no: int) -> tuple[str, dict]:
    """Convert one CSV row to (key, JSON-serialisable value)."""
    # Transaction id from the row number (row 1734 -> "tx-001734"); also used as the message key
    tx_id = f"tx-{row_no:06d}"
    # event_time = the moment the message is sent (UTC); Spark uses it to measure end-to-end latency
    value = {"tx_id": tx_id,
             "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")}
    # Copy every CSV column (Time, V1..V28, Amount, Class) as a number.
    # Class is the true label: the model never uses it, it is only for live evaluation.
    for col, raw in row.items():
        raw = raw.strip().strip('"')
        value[col] = int(float(raw)) if col == "Class" else float(raw)
    return tx_id, value


class Stats:
    def __init__(self) -> None:
        self.sent = 0
        self.failed = 0
        self.frauds = 0
        self.partitions: Counter = Counter()
        self.t0 = time.time()

    def delivery_report(self, err, msg) -> None:
        """Called by the Kafka client once the broker confirms (or rejects) a message."""
        # failed=0 at the end means no message was lost; partitions shows the P0/P1/P2 spread
        if err is not None:
            self.failed += 1
            print(f"  delivery failed for {msg.key()}: {err}", file=sys.stderr)
        else:
            self.partitions[msg.partition()] += 1

    def line(self) -> str:
        elapsed = time.time() - self.t0
        parts = " ".join(f"P{p}={n}" for p, n in sorted(self.partitions.items()))
        return (f"sent={self.sent:,}  frauds={self.frauds}  failed={self.failed}  "
                f"rate={self.sent / elapsed if elapsed else 0:.1f}/s  [{parts}]")


def main() -> None:
    args = parse_args()
    if not args.csv.exists():
        sys.exit(f"Not found: {args.csv}\nRun 'python model/split_data.py' first.")
    if args.rate <= 0:
        sys.exit("--rate must be > 0")

    producer = None
    if not args.dry_run:
        from confluent_kafka import Producer  # imported here so --dry-run works without Kafka
        # Reliability settings: acks=all -> no message is lost, idempotence -> no message is duplicated
        producer = Producer({
            "bootstrap.servers": args.bootstrap,
            "acks": "all",                  # wait until all in-sync replicas have the message
            "enable.idempotence": True,     # no duplicates on retry
            "linger.ms": 5,                 # wait up to 5 ms to send messages in small batches
            "client.id": "fraud-producer",
        })
        try:  # fail fast if Kafka is not reachable or the topic is missing
            topics = producer.list_topics(timeout=10).topics
        except Exception as e:  # noqa: BLE001
            sys.exit(f"Cannot reach Kafka at {args.bootstrap}: {e}\nIs 'docker compose up -d' running?")
        if args.topic not in topics:
            sys.exit(f"Topic '{args.topic}' does not exist. Check 'docker compose logs kafka-init'.")

    stop = {"flag": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))  # Ctrl+C -> clean shutdown

    stats = Stats()
    interval = 1.0 / args.rate          # e.g. 20 msg/s -> one message every 0.05 s
    next_send = time.perf_counter()
    mode = "DRY RUN" if args.dry_run else f"topic '{args.topic}' @ {args.bootstrap}"
    print(f"Producing from {args.csv.name} -> {mode}  |  rate={args.rate}/s  start={args.start}  "
          f"limit={args.limit or 'all'}  (Ctrl+C to stop)")

    # Main loop: read stream.csv row by row and publish each row to Kafka
    with args.csv.open(newline="") as f:
        for row_no, row in enumerate(csv.DictReader(f)):
            if row_no < args.start:
                continue
            if stop["flag"] or (args.limit and stats.sent >= args.limit):
                break

            key, value = to_message(row, row_no)
            if args.dry_run:
                print(json.dumps(value))
            else:
                # >>> Publish to Kafka: topic "events", key = tx_id (Kafka picks the partition
                # from the key's hash), value = the transaction as JSON
                producer.produce(args.topic, key=key, value=json.dumps(value),
                                 on_delivery=stats.delivery_report)
                producer.poll(0)  # serve delivery callbacks

            stats.sent += 1
            stats.frauds += value["Class"]
            if value["Class"] == 1:
                print(f"  >> fraud transaction sent: {key}  Amount={value['Amount']:.2f}")
            if stats.sent % LOG_EVERY == 0:
                print("  " + stats.line())

            # keep a steady rate without drifting
            next_send += interval
            sleep_for = next_send - time.perf_counter()
            if sleep_for > 0:
                time.sleep(sleep_for)
            else:
                next_send = time.perf_counter()

    # Wait until every buffered message has been delivered before exiting
    if producer is not None:
        remaining = producer.flush(10)
        if remaining:
            print(f"WARNING: {remaining} messages were not delivered", file=sys.stderr)
    print("Done. " + stats.line())


if __name__ == "__main__":
    main()
