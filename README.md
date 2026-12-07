# Real-Time Credit Card Fraud Detection
### Kafka · Spark Structured Streaming · MLlib · PostgreSQL · Grafana

An end-to-end streaming analytics system: credit card transactions are streamed through a 3-broker
Kafka cluster, Spark Structured Streaming scores every micro-batch with an MLlib model, a second
consumer group archives the raw events, and the results are shown on a live Grafana dashboard.

**Dataset:** [Credit Card Fraud Detection — ULB MLG (Kaggle)](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud)
284,807 transactions, 492 frauds (~0.17%) · `Time`, `V1–V28` (PCA), `Amount`, `Class`

## Architecture

```
                                                   ┌──► Group A: Spark Structured Streaming ──► predictions ──┐
creditcard.csv ──► Producer ──► Kafka (KRaft) ─────┤     (parse → MLlib pipeline → threshold)                 ├──► PostgreSQL ──► Grafana
  (stream part)     (JSON)      3 brokers          │                                                          │
                                topic "events"     └──► Group B: Archiver ──────────────────► raw_events ─────┘
                                3 partitions, RF=2
```

The model is trained **offline** on the first 70% of the data (by time) and applied to the stream (last 30%).

## Project structure

| Path | Contents |
|---|---|
| `docker-compose.yml` | All services: Kafka ×3, topic init, Kafka UI, PostgreSQL, Spark, archiver, producer, Grafana |
| `data/` | Put `creditcard.csv` here (not committed) |
| `model/` | Time-based split (`split_data.py`) and offline training/evaluation (`train.py`) |
| `spark/` | Spark Docker image + Structured Streaming job (`stream_job.py`, consumer group A) |
| `producer/` | CSV → Kafka JSON producer |
| `archiver/` | Raw event archiver (consumer group B) |
| `db/` | PostgreSQL schema (`predictions`, `raw_events`) |
| `grafana/` | Provisioned data source + "Fraud Monitor" dashboard |
| `docker/` | Image for the Python services (producer, archiver) |
| `scripts/` | Kafka smoke test |

## Quick start

Requirements: Docker Desktop (≈ 8 GB RAM for Docker), Python 3.10+.

```bash
# 1. Data: download creditcard.csv from Kaggle into data/, then split it by time
python model/split_data.py

# 2. Train the model offline (~5–10 min)
docker compose build spark-train
docker compose run --rm spark-train

# 3. Start everything, including the producer
docker compose --profile demo up -d
```

Then open:

| Service | URL |
|---|---|
| Grafana — Fraud Monitor | http://localhost:3001 |
| Spark UI (Structured Streaming tab) | http://localhost:4040 |
| Kafka UI (topics, consumer groups) | http://localhost:8090 |

`docker compose up -d` (without `--profile demo`) starts the same system **without** the producer,
so you can send data yourself from the host (see below).

## Step by step

### Kafka cluster + smoke test
```bash
docker compose up -d kafka-1 kafka-2 kafka-3 kafka-init kafka-ui
docker compose logs kafka-init              # layout of the "events" topic

python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python scripts/smoke_test.py                # sends and reads back 9 test messages
```

### Producer (from the host)
```bash
python producer/producer.py --limit 50 --rate 10     # quick test
python producer/producer.py --rate 50                # full stream (Ctrl+C to stop)
```
Options: `--rate` messages/second, `--start` rows to skip, `--limit` max messages, `--dry-run` print only.
In Docker the rate is set with `PRODUCER_RATE` in `.env`.

### Consumers
```bash
docker compose up -d spark-streaming archiver
docker compose logs -f spark-streaming      # group A: micro-batch summaries
docker compose logs -f archiver             # group B: archived events
```

### Query the results
```bash
docker exec -it postgres psql -U fraud -d fraud -c "SELECT count(*), sum(prediction) AS alerts, sum(label) AS frauds FROM predictions;"
docker exec -it postgres psql -U fraud -d fraud -c "SELECT count(*) FROM raw_events;"
```

### Stopping
```bash
docker compose --profile demo down      # stop everything, keep the data
docker compose --profile demo down -v   # stop everything and delete all data (Kafka, PostgreSQL, checkpoints)
```

## Connection details

| From | Kafka bootstrap servers |
|---|---|
| Host machine (Python scripts) | `localhost:29092,localhost:29093,localhost:29094` |
| Inside the Docker network | `kafka-1:19092,kafka-2:19092,kafka-3:19092` |

PostgreSQL: `localhost:5433`, database/user/password `fraud`. Grafana admin: `admin` / `admin`.
These credentials are for local development only.
