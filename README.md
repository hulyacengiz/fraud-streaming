# Real-Time Credit Card Fraud Detection
### Kafka · Spark Structured Streaming · MLlib · Live Dashboard

An end-to-end streaming analytics system: credit card transactions are streamed through Kafka,
Spark Structured Streaming scores every micro-batch with an MLlib model, and the results are shown
on a live dashboard.

**Dataset:** [Credit Card Fraud Detection — ULB MLG (Kaggle)](https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud)
284,807 transactions, 492 frauds (~0.17%) · `Time`, `V1–V28` (PCA), `Amount`, `Class`

## Architecture

```
creditcard.csv ──► Producer ──► Kafka (3 brokers, KRaft) ──┬──► Group A: Spark Streaming + MLlib ──► Results store ──► Dashboard
                    (JSON)       topic "events"            │
                                 3 partitions, RF=2        └──► Group B: Archive consumer ──► Raw event archive
```

## Project structure

| Path | Contents | Phase |
|---|---|---|
| `docker-compose.yml` | Kafka cluster, topic init, Kafka UI, PostgreSQL, Spark services | 1 ✅ |
| `scripts/` | Helper and test scripts | 1 ✅ |
| `data/` | Put `creditcard.csv` here (not committed) | 0 |
| `model/` | Time-based split, offline training, evaluation | 2 ✅ |
| `spark/` | Spark Docker image (Phase 2) + streaming consumer (Group A, Phase 4) | 2 ✅ / 4 ✅ |
| `db/` | PostgreSQL schema (`predictions`, `raw_events`) | 4 ✅ |
| `producer/` | CSV → Kafka JSON producer | 3 ✅ |
| `grafana/` | Grafana data source + "Fraud Monitor" dashboard (provisioned) | 5 ✅ |
| `archiver/` | Raw event archive consumer (Group B) | 6 |

## Getting started

### Requirements
- Docker Desktop (at least ~6 GB RAM available)
- Python 3.10+

### 1. Dataset
Download `creditcard.csv` from Kaggle and put it in `data/`:
```bash
kaggle datasets download -d mlg-ulb/creditcardfraud -p data --unzip
```

### 2. Start the Kafka cluster
```bash
docker compose up -d
docker compose logs kafka-init      # layout of the "events" topic
```
Kafka UI: http://localhost:8090

### 3. Smoke test
```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python scripts/smoke_test.py
```
Expected: 3 brokers, a leader + 2 replicas per partition, `9/9 messages read back`, `OK`.

### 4. Split the data and train the model (Phase 2)
```bash
python model/split_data.py                  # data/splits/history.csv (70%) + stream.csv (30%)
docker compose build spark-train            # ~5 min the first time
docker compose run --rm spark-train         # models/fraud_pipeline + models/metrics.json
```

### 5. Stream transactions to Kafka (Phase 3)
```bash
python producer/producer.py --limit 50 --rate 10     # quick test
python producer/producer.py --rate 20                # full stream (Ctrl+C to stop)
```
Options: `--rate` messages/second, `--start` rows to skip, `--limit` max messages, `--dry-run` print only.

### 6. Start the streaming consumer (Phase 4)
```bash
docker compose up -d postgres spark-streaming
docker compose logs -f spark-streaming      # micro-batch summaries (Ctrl+C to stop following)
python producer/producer.py --rate 20       # in a second terminal
```
- Spark UI: http://localhost:4040 (Structured Streaming tab: input rate, processing time)
- Query the results:
  `docker exec -it postgres psql -U fraud -d fraud -c "SELECT count(*), sum(prediction) FROM predictions;"`

### 7. Live dashboard (Phase 5)
```bash
docker compose up -d grafana
```
Open http://localhost:3001 — the **Fraud Monitor** dashboard opens directly (refreshes every 5 s).
Log in with `admin` / `admin` only if you want to edit panels.

### Stopping
```bash
docker compose down        # keeps Kafka data
docker compose down -v     # also deletes Kafka data
```

## Connection addresses

| From | Bootstrap servers |
|---|---|
| Host machine (Python scripts) | `localhost:29092,localhost:29093,localhost:29094` |
| Inside the Docker network (Spark, etc.) | `kafka-1:19092,kafka-2:19092,kafka-3:19092` |

| Service | URL / address |
|---|---|
| Kafka UI | http://localhost:8090 |
| Spark UI | http://localhost:4040 |
| Grafana | http://localhost:3001 (`admin` / `admin`) |
| PostgreSQL | `localhost:5433`, database/user/password `fraud` (local development only) |
