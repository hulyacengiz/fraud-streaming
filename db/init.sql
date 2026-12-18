-- Runs once, when the PostgreSQL container is created for the first time.

-- Group A: one row per scored transaction, written by Spark Structured Streaming (Phase 4)
CREATE TABLE IF NOT EXISTS predictions (
    id                BIGSERIAL PRIMARY KEY,
    tx_id             TEXT             NOT NULL,
    event_time        TIMESTAMPTZ      NOT NULL,   -- when the producer sent the transaction
    amount            DOUBLE PRECISION NOT NULL,
    fraud_probability DOUBLE PRECISION NOT NULL,   -- model output P(fraud)
    prediction        INTEGER          NOT NULL,   -- 1 = fraud alert (probability >= threshold)
    label             INTEGER,                     -- true class from the dataset (for live evaluation)
    kafka_partition   INTEGER          NOT NULL,
    kafka_offset      BIGINT           NOT NULL,   -- partition + offset = the message's address in Kafka
    batch_id          BIGINT           NOT NULL,   -- Spark micro-batch id
    processed_at      TIMESTAMPTZ      NOT NULL    -- when Spark scored the transaction
);
-- Indexes speed up the Grafana queries, which all filter on event_time (last 15 minutes)
CREATE INDEX IF NOT EXISTS idx_predictions_event_time ON predictions (event_time);
CREATE INDEX IF NOT EXISTS idx_predictions_alerts     ON predictions (event_time) WHERE prediction = 1;

-- Group B: raw events archived by the archive consumer (Phase 6)
CREATE TABLE IF NOT EXISTS raw_events (
    id              BIGSERIAL PRIMARY KEY,
    tx_id           TEXT        NOT NULL,
    event_time      TIMESTAMPTZ,
    payload         JSONB       NOT NULL,          -- the original Kafka message
    kafka_partition INTEGER     NOT NULL,
    kafka_offset    BIGINT      NOT NULL,
    archived_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (kafka_partition, kafka_offset)         -- makes re-archiving the same message a no-op
);
CREATE INDEX IF NOT EXISTS idx_raw_events_event_time ON raw_events (event_time);
