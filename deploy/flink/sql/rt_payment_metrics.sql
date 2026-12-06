-- Flink SQL job: realtime payment metrics (fast path, Phase 1).
--
-- The row time is the Kafka record timestamp, not payload event_time: the
-- replayed dataset carries 2019 timestamps, so windows and the Grafana axis
-- have to follow wall-clock time instead.
--
-- No early-fire is used: emission cadence is window (5 s) + watermark (2 s).
-- The last window is only emitted once newer data moves the watermark on.
--
-- Topic names and the PostgreSQL password below are the development defaults;
-- scripts/flink_submit.sh fills in ECOMMERCE_TOPIC, ECOMMERCE_PAYMENTS_TOPIC
-- and ECOMMERCE_POSTGRES_PASSWORD when they are set.

SET 'pipeline.name' = 'ecommerce-rt-payment-metrics';
SET 'parallelism.default' = '1';
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.source.idle-timeout' = '5s';
SET 'table.exec.state.ttl' = '1h';
SET 'execution.attached' = 'false';

CREATE TABLE purchases (
    event_id       STRING,
    event_time     STRING,
    event_type     STRING,
    product_id     BIGINT,
    user_id        BIGINT,
    price          STRING,
    checkout_unit_price STRING,
    quantity       INT,
    payment_status STRING,
    ingestion_time DOUBLE,
    kafka_ts       TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
    WATERMARK FOR kafka_ts AS kafka_ts - INTERVAL '2' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'ecommerce.events.replay',
    'properties.bootstrap.servers' = 'kafka:19092',
    'properties.group.id' = 'flink-rt-metrics',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

-- The payments topic has no ingestion_time, so its latency origin is kafka_ts.
CREATE TABLE declines (
    event_id       STRING,
    event_time     STRING,
    event_type     STRING,
    product_id     BIGINT,
    user_id        BIGINT,
    amount         STRING,
    payment_status STRING,
    kafka_ts       TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
    WATERMARK FOR kafka_ts AS kafka_ts - INTERVAL '2' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'ecommerce.payments',
    'properties.bootstrap.servers' = 'kafka:19092',
    'properties.group.id' = 'flink-rt-declines',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE VIEW payments_unified AS
SELECT kafka_ts,
       product_id,
       user_id,
       event_id,
       'SUCCEEDED' AS status,
       -- The Oracle path sends the order TOTAL in price (and the per-unit price
       -- in checkout_unit_price); other sources send a unit price.
       CASE WHEN checkout_unit_price IS NOT NULL
            THEN CAST(price AS DECIMAL(20, 2))
            ELSE CAST(price AS DECIMAL(20, 2)) * COALESCE(quantity, 1) END AS amount,
       COALESCE(TO_TIMESTAMP_LTZ(CAST(ingestion_time * 1000 AS BIGINT), 3),
                kafka_ts) AS producer_ts
FROM purchases
WHERE event_type = 'purchase'
UNION ALL
SELECT kafka_ts,
       product_id,
       user_id,
       event_id,
       'DECLINED' AS status,
       CAST(amount AS DECIMAL(20, 2)) AS amount,
       kafka_ts AS producer_ts
FROM declines;

-- The JDBC connector cannot convert TIMESTAMP_LTZ, so the sink uses plain
-- TIMESTAMP(3) columns (UTC wall clock) and the INSERT casts the window and
-- Kafka timestamps. Containers run with TZ=UTC.
CREATE TABLE rt_payment_minute (
    window_start     TIMESTAMP(3),
    window_end       TIMESTAMP(3),
    product_id       BIGINT,
    status           STRING,
    tx_count         BIGINT,
    amount_sum       DECIMAL(20, 2),
    last_kafka_ts    TIMESTAMP(3),
    last_producer_ts TIMESTAMP(3),
    emitted_at       TIMESTAMP(3),
    PRIMARY KEY (window_start, product_id, status) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/ecommerce',
    'table-name' = 'rt_payment_minute',
    'username' = 'ecommerce',
    'password' = 'ecommerce_dev_password',
    'sink.buffer-flush.max-rows' = '200',
    'sink.buffer-flush.interval' = '1s'
);

INSERT INTO rt_payment_minute
SELECT CAST(window_start AS TIMESTAMP(3)),
       CAST(window_end AS TIMESTAMP(3)),
       product_id,
       status,
       tx_count,
       amount_sum,
       CAST(last_kafka_ts AS TIMESTAMP(3)),
       CAST(last_producer_ts AS TIMESTAMP(3)),
       CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))
FROM (
    SELECT window_start,
           window_end,
           product_id,
           status,
           COUNT(*) AS tx_count,
           SUM(amount) AS amount_sum,
           MAX(kafka_ts) AS last_kafka_ts,
           MAX(producer_ts) AS last_producer_ts
    FROM TABLE(TUMBLE(TABLE payments_unified, DESCRIPTOR(kafka_ts),
                      INTERVAL '5' SECOND))
    GROUP BY window_start, window_end, product_id, status
);
