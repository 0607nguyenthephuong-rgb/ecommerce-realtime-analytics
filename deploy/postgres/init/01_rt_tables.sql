-- Realtime serving tables for the Flink fast path (Phase 1).

CREATE TABLE IF NOT EXISTS rt_payment_minute (
    window_start     timestamptz    NOT NULL,
    window_end       timestamptz    NOT NULL,
    product_id       bigint         NOT NULL,
    status           text           NOT NULL,
    tx_count         bigint         NOT NULL,
    amount_sum       numeric(20, 2) NOT NULL,
    last_kafka_ts    timestamptz,
    last_producer_ts timestamptz,
    emitted_at       timestamptz,
    PRIMARY KEY (window_start, product_id, status)
);

CREATE INDEX IF NOT EXISTS ix_rt_payment_minute_window
    ON rt_payment_minute (window_start DESC);

-- Latency origin: payload ingestion_time when present (purchases), otherwise
-- the Kafka record timestamp (declines have no ingestion_time).
CREATE OR REPLACE VIEW v_rt_latency AS
SELECT window_start,
       product_id,
       status,
       tx_count,
       amount_sum,
       COALESCE(last_producer_ts, last_kafka_ts) AS latency_origin,
       emitted_at,
       (EXTRACT(EPOCH FROM (emitted_at
            - COALESCE(last_producer_ts, last_kafka_ts))) * 1000)::bigint AS latency_ms
FROM rt_payment_minute
WHERE emitted_at IS NOT NULL
  AND COALESCE(last_producer_ts, last_kafka_ts) IS NOT NULL;

-- Card-testing alerts produced by the Flink CEP job. The primary key makes a
-- restart from checkpoint idempotent: the JDBC sink upserts instead of failing.
CREATE TABLE IF NOT EXISTS fraud_alerts (
    user_id             bigint         NOT NULL,
    approved_at         timestamptz    NOT NULL,
    first_decline       timestamptz,
    declines            bigint         NOT NULL,
    avg_declined_amount numeric(20, 2),
    approved_amount     numeric(20, 2),
    detected_at         timestamptz,
    PRIMARY KEY (user_id, approved_at)
);
