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

---

## Requirements

- **Docker Desktop** with at least **8 GB of RAM** available to Docker (Windows, macOS incl. Apple Silicon, or Linux)
- **Python 3.10+** (only for splitting the dataset and the optional host scripts)
- **Internet access on the first start** (Docker images and Spark's Kafka/PostgreSQL connectors are downloaded)
- Free host ports: `29092-29094`, `8090`, `3001`, `4040`, `5433` — all can be changed, see [Configuration](#configuration)

## Quick start

### 1. Get the dataset (not included in the repository — ~150 MB)

**Option A — browser**
1. Open https://www.kaggle.com/datasets/mlg-ulb/creditcardfraud and sign in (a free Kaggle account is needed).
2. Click **Download** and unzip the archive.
3. Copy **`creditcard.csv`** into the **`data/`** folder of this project.

**Option B — Kaggle CLI** (needs an API token in `~/.kaggle/kaggle.json`)
```bash
pip install kaggle
kaggle datasets download -d mlg-ulb/creditcardfraud -p data --unzip
```

Check: `data/creditcard.csv` exists and is about **150 MB** (284,808 lines including the header).

### 2. Split the data by time
```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python model/split_data.py         # -> data/splits/history.csv (70%) + data/splits/stream.csv (30%)
```

### 3. (Optional) Retrain the model
A trained model is **already included** in `models/` (`fraud_pipeline/` + `metrics.json`), so you can skip this step.
To retrain it (≈ 5–10 minutes):
```bash
docker compose build spark-train
docker compose run --rm spark-train
```

### 4. Start the whole system
```bash
docker compose --profile demo up -d
```
The first start takes a few minutes (image builds and downloads). Then open:

| Service | URL |
|---|---|
| **Grafana — Fraud Monitor** (live dashboard) | http://localhost:3001 |
| Spark UI (Structured Streaming tab) | http://localhost:4040 |
| Kafka UI (brokers, topics, consumer groups) | http://localhost:8090 |

The dashboard starts filling within a minute. The producer sends 20 transactions/second
(`PRODUCER_RATE` in `.env`); stop it at any time with `docker compose stop producer`.

### 5. Stop
```bash
docker compose --profile demo down       # stop everything, keep the data
docker compose --profile demo down -v    # stop everything and delete all data (Kafka, PostgreSQL, checkpoints)
```

---

## Useful commands

```bash
docker compose --profile demo ps -a                # status of all services
docker compose logs -f spark-streaming             # group A: micro-batch summaries
docker compose logs -f archiver                    # group B: archived events
docker compose logs producer                       # producer progress

# Topic layout (partitions, leaders, replicas, ISR)
docker compose exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:19092 --describe --topic events

# Results in PostgreSQL
docker compose exec postgres psql -U fraud -d fraud -c "SELECT count(*), sum(prediction) AS alerts, sum(label) AS frauds FROM predictions;"
docker compose exec postgres psql -U fraud -d fraud -c "SELECT count(*) FROM raw_events;"

# Producer from the host instead of the container (virtual environment active)
python producer/producer.py --rate 20 --limit 1000      # options: --rate --start --limit --dry-run

# Threshold analysis (writes docs/figures/threshold_analysis.png)
python model/threshold_analysis.py
```

## Configuration

All settings are in **`.env`**:

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_HOST_PORT_1/2/3` | 29092 / 29093 / 29094 | Kafka ports on the host |
| `KAFKA_UI_PORT` | 8090 | Kafka UI |
| `GRAFANA_PORT` | 3001 | Grafana |
| `SPARK_UI_PORT` | 4040 | Spark UI |
| `PG_HOST_PORT` | 5433 | PostgreSQL |
| `PRODUCER_RATE` | 20 | Messages per second sent by the producer container |
| `PG_DB`, `PG_USER`, `PG_PASSWORD` | fraud | Database credentials (local development only) |

If you change a Kafka or PostgreSQL port, also tell the **host** scripts (the containers are not affected):
```bash
export KAFKA_BOOTSTRAP=localhost:<port1>,localhost:<port2>,localhost:<port3>   # Windows: set KAFKA_BOOTSTRAP=...
export PG_DSN=postgresql://fraud:fraud@localhost:<pg-port>/fraud
```

## Troubleshooting

| Problem | Fix |
|---|---|
| `Ports are not available` / `port is already allocated` | Change the port in `.env`, then `docker compose --profile demo up -d` again |
| `The container name "/fraud-..." is already in use` | An old container has the same name: `docker rm -f <name>` |
| `spark-streaming` keeps restarting | `docker compose logs spark-streaming` — usually `models/` is missing (run step 3) or the connector download failed (check the internet connection) |
| `producer` exits immediately | `data/splits/stream.csv` is missing — run step 2 |
| Grafana shows "No data" | Make sure the producer is running and the time range (top right) is "Last 15 minutes" |
| Docker runs out of memory | Give Docker at least 8 GB (Docker Desktop → Settings → Resources, or `.wslconfig` on Windows/WSL 2) |

---

## Project structure

| Path | Contents |
|---|---|
| `docker-compose.yml` | All services: Kafka ×3, topic init, Kafka UI, PostgreSQL, Spark, archiver, producer, Grafana |
| `.env` | Ports, credentials, producer rate |
| `data/` | Put `creditcard.csv` here (not committed); `splits/` is created by `split_data.py` |
| `model/` | Time-based split, offline training/evaluation, threshold analysis |
| `models/` | Trained pipeline (`fraud_pipeline/`) and evaluation results (`metrics.json`) |
| `spark/` | Spark Docker image + Structured Streaming job (`stream_job.py`, consumer group A) |
| `producer/` | CSV → Kafka JSON producer |
| `archiver/` | Raw event archiver (consumer group B) |
| `db/` | PostgreSQL schema (`predictions`, `raw_events`) |
| `grafana/` | Provisioned data source + "Fraud Monitor" dashboard |
| `docker/` | Image for the Python services (producer, archiver) |
| `scripts/` | Kafka smoke test |
| `docs/figures/` | Charts used in the documentation |
