"""Phase 4 — Spark Structured Streaming consumer (Consumer Group A).

Pipeline for every micro-batch (every 5 seconds):
  Kafka "events" --readStream--> parse JSON into columns --> MLlib pipeline (pre-processing + model)
  --> fraud_probability + prediction --foreachBatch--> PostgreSQL table "predictions" (+ console summary)

Offsets: Spark's checkpoint is the source of truth. After each batch is stored, the processed offsets
are ALSO committed to Kafka under the group "group-a-spark" — for monitoring only, so that Kafka tools
(Kafka UI -> Consumers) can show consumer group A and its lag next to group B.

The pre-processing steps live inside the saved pipeline (models/fraud_pipeline), so streaming data
is transformed exactly like the training data. The decision threshold is read from models/metrics.json.

Runs as the "spark-streaming" service:  docker compose up -d spark-streaming
"""
import json
import os
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

ROOT = Path(__file__).resolve().parent.parent
MODEL_DIR = ROOT / "models" / "fraud_pipeline"
METRICS_JSON = ROOT / "models" / "metrics.json"

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")
STARTING_OFFSETS = os.getenv("STARTING_OFFSETS", "latest")      # "latest" or "earliest"
TRIGGER = os.getenv("TRIGGER_INTERVAL", "5 seconds")
CHECKPOINT = os.getenv("CHECKPOINT_DIR", "/checkpoints/predictions")
MONITOR_GROUP_ID = os.getenv("MONITOR_GROUP_ID", "group-a-spark")
PG_URL = os.getenv("PG_URL", "jdbc:postgresql://postgres:5432/fraud")
PG_PROPS = {"user": os.getenv("PG_USER", "fraud"), "password": os.getenv("PG_PASSWORD", "fraud"),
            "driver": "org.postgresql.Driver"}

V_COLS = [f"V{i}" for i in range(1, 29)]
# Expected structure of one Kafka message (the JSON sent by the producer), with a type for every field
EVENT_SCHEMA = StructType(
    [StructField("tx_id", StringType()), StructField("event_time", StringType()),
     StructField("Time", DoubleType())]
    + [StructField(c, DoubleType()) for c in V_COLS]
    + [StructField("Amount", DoubleType()), StructField("Class", IntegerType())]
)
# Columns written to the PostgreSQL table "predictions" (see db/init.sql)
OUTPUT_COLS = ["tx_id", "event_time", "amount", "fraud_probability", "prediction", "label",
               "kafka_partition", "kafka_offset", "batch_id", "processed_at"]


def parse_events(kafka_df: DataFrame) -> DataFrame:
    """Kafka records (binary key/value) -> one typed column per JSON field.
    Messages that are not transactions (e.g. old smoke-test messages) are dropped."""
    # Kafka delivers the value as bytes: cast to string, parse the JSON with the schema,
    # and keep the message's Kafka address (partition + offset) next to its fields
    return (kafka_df
            .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"),
                    F.col("partition").alias("kafka_partition"),
                    F.col("offset").alias("kafka_offset"))
            .select("e.*", "kafka_partition", "kafka_offset")
            .where(F.col("tx_id").isNotNull() & F.col("Amount").isNotNull())
            .withColumn("event_time", F.to_timestamp("event_time")))


def score(events: DataFrame, model: PipelineModel, threshold: float) -> DataFrame:
    """Apply the saved pipeline and turn P(fraud) into a 0/1 alert using the tuned threshold."""
    # >>> Scoring: transform() runs all pipeline stages (log_amount/hour -> 30-feature vector ->
    # scaling -> Random Forest). "probability" is [P(normal), P(fraud)]; index 1 is P(fraud).
    # Alert (prediction = 1) when P(fraud) >= threshold (0.5). Class is kept only as "label".
    return (model.transform(events)
            .withColumn("fraud_probability", vector_to_array("probability")[1])
            .withColumn("prediction", (F.col("fraud_probability") >= threshold).cast("int"))
            .withColumnRenamed("Amount", "amount")
            .withColumnRenamed("Class", "label"))


def write_to_postgres(df: DataFrame) -> None:
    # Append the batch's rows to the "predictions" table over JDBC
    df.write.jdbc(PG_URL, "predictions", mode="append", properties=PG_PROPS)


class OffsetReporter:
    """Commits the offsets Spark has processed to Kafka under MONITOR_GROUP_ID (monitoring only).
    Never stops the stream: any error is printed and ignored."""

    def __init__(self) -> None:
        from confluent_kafka import Consumer
        self._consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": MONITOR_GROUP_ID,
                                   "enable.auto.commit": False, "client.id": "spark-offset-reporter"})

    def report(self, out: DataFrame) -> None:
        from confluent_kafka import TopicPartition
        try:
            last = out.groupBy("kafka_partition").agg(F.max("kafka_offset").alias("o")).collect()
            # Kafka convention: the committed offset is the NEXT message to read -> last + 1
            offsets = [TopicPartition(KAFKA_TOPIC, r.kafka_partition, r.o + 1) for r in last]
            if offsets:
                self._consumer.commit(offsets=offsets, asynchronous=False)
        except Exception as e:  # noqa: BLE001  monitoring must never break the pipeline
            print(f"(offset report skipped: {e})")


def make_batch_writer(threshold: float, reporter: "OffsetReporter | None" = None):
    # Called by foreachBatch once per micro-batch (every 5 s, ~100 transactions at 20 msg/s)
    def write_batch(batch_df: DataFrame, batch_id: int) -> None:
        # Add the batch number and the processing time (latency = processed_at - event_time)
        out = (batch_df
               .withColumn("batch_id", F.lit(batch_id).cast("long"))
               .withColumn("processed_at", F.current_timestamp())
               .select(*OUTPUT_COLS)
               .persist())
        n = out.count()
        if n == 0:
            out.unpersist()
            return

        # 1) store the predictions, 2) report the processed offsets to Kafka (monitoring only)
        write_to_postgres(out)
        if reporter is not None:
            reporter.report(out)

        # Console summary of the batch: alerts and TP/FP/FN against the true label
        c = out.agg(
            F.sum("prediction").alias("alerts"),
            F.sum(F.when((F.col("prediction") == 1) & (F.col("label") == 1), 1).otherwise(0)).alias("tp"),
            F.sum(F.when((F.col("prediction") == 1) & (F.col("label") == 0), 1).otherwise(0)).alias("fp"),
            F.sum(F.when((F.col("prediction") == 0) & (F.col("label") == 1), 1).otherwise(0)).alias("fn"),
        ).first()
        print(f"\n---------- Batch {batch_id}: {n} records | alerts={c.alerts} "
              f"(TP={c.tp} FP={c.fp} FN={c.fn}) | threshold={threshold} ----------")
        (out.orderBy(F.desc("fraud_probability"))
            .select("tx_id", "kafka_partition", F.round("amount", 2).alias("amount"),
                    F.round("fraud_probability", 4).alias("probability"), "prediction", "label")
            .show(5, truncate=False))
        out.unpersist()
    return write_batch


def main() -> None:
    spark = (SparkSession.builder.appName("fraud-streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    # Load the model trained offline (no training here) and the decision threshold chosen on the test set
    model = PipelineModel.load(str(MODEL_DIR))
    meta = json.loads(METRICS_JSON.read_text())
    threshold = float(meta["threshold"])
    print(f"Loaded model '{meta['selected_model']}' (threshold {threshold}) from {MODEL_DIR}")
    print(f"Reading topic '{KAFKA_TOPIC}' from {KAFKA_BOOTSTRAP} (startingOffsets={STARTING_OFFSETS}), "
          f"trigger every {TRIGGER}, writing to {PG_URL}")

    # >>> Read the Kafka topic "events" (all 3 partitions) as an unbounded streaming table
    kafka_df = (spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                .option("subscribe", KAFKA_TOPIC)
                .option("startingOffsets", STARTING_OFFSETS)
                .option("groupIdPrefix", "spark-kafka-source")
                .option("maxOffsetsPerTrigger", 2000)        # back-pressure: max records per batch
                .option("failOnDataLoss", "false")
                .load())

    scored = score(parse_events(kafka_df), model, threshold)

    # Start the query: a micro-batch every 5 s, written by write_batch. The checkpoint stores which
    # offsets were processed, so after a restart Spark continues where it stopped (no message skipped).
    query = (scored.writeStream
             .foreachBatch(make_batch_writer(threshold, OffsetReporter()))
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .queryName("fraud-scoring")
             .start())
    print("Streaming query started. Spark UI: http://localhost:4040")
    query.awaitTermination()


if __name__ == "__main__":
    main()
