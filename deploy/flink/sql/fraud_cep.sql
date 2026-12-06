-- Flink SQL job 2: card-testing detection with MATCH_RECOGNIZE (Phase 2).
--
-- Pattern: for one user, 3-5 DECLINED payments followed by a SUCCEEDED payment
-- of at least 100, all inside a 2 minute window. Row time is the Kafka record
-- timestamp, like the metrics job, and the two Kafka sources use their own
-- consumer group so they do not share committed offsets with job 1.
--
-- Topic names and the PostgreSQL password below are the development defaults;
-- scripts/flink_submit.sh fills in ECOMMERCE_TOPIC, ECOMMERCE_PAYMENTS_TOPIC
-- and ECOMMERCE_POSTGRES_PASSWORD when they are set.
--
-- Dual sink: ecommerce.alerts (Kafka, for Kafdrop) and fraud_alerts (Postgres,
-- upsert on (user_id, approved_at) so a checkpoint restart cannot duplicate rows).

SET 'pipeline.name' = 'ecommerce-fraud-cep';
SET 'parallelism.default' = '1';
SET 'table.local-time-zone' = 'UTC';
SET 'table.exec.source.idle-timeout' = '3s';
SET 'table.exec.state.ttl' = '10min';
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
    'properties.group.id' = 'flink-cep-purchases',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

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
    'properties.group.id' = 'flink-cep-declines',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json',
    'json.ignore-parse-errors' = 'true'
);

CREATE VIEW payments_unified AS
SELECT kafka_ts, product_id, user_id, event_id,
       'SUCCEEDED' AS status,
       -- The Oracle path sends the order TOTAL in price (and the per-unit price
       -- in checkout_unit_price); other sources send a unit price.
       CASE WHEN checkout_unit_price IS NOT NULL
            THEN CAST(price AS DECIMAL(20, 2))
            ELSE CAST(price AS DECIMAL(20, 2)) * COALESCE(quantity, 1) END AS amount
FROM purchases
WHERE event_type = 'purchase'
UNION ALL
SELECT kafka_ts, product_id, user_id, event_id,
       'DECLINED' AS status,
       CAST(amount AS DECIMAL(20, 2)) AS amount
FROM declines;

CREATE TABLE alerts_kafka (
    alert_type         STRING,
    user_id            BIGINT,
    first_decline      STRING,
    approved_at        STRING,
    declines           BIGINT,
    avg_declined_amount DECIMAL(20, 2),
    approved_amount    DECIMAL(20, 2),
    detected_at        STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'ecommerce.alerts',
    'properties.bootstrap.servers' = 'kafka:19092',
    'format' = 'json'
);

CREATE TABLE fraud_alerts (
    user_id            BIGINT,
    approved_at        TIMESTAMP(3),
    first_decline      TIMESTAMP(3),
    declines           BIGINT,
    avg_declined_amount DECIMAL(20, 2),
    approved_amount    DECIMAL(20, 2),
    detected_at        TIMESTAMP(3),
    PRIMARY KEY (user_id, approved_at) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://postgres:5432/ecommerce',
    'table-name' = 'fraud_alerts',
    'username' = 'ecommerce',
    'password' = 'ecommerce_dev_password',
    'sink.buffer-flush.max-rows' = '50',
    'sink.buffer-flush.interval' = '1s'
);

-- The pattern is defined once and both sinks read the same view, so the two
-- outputs cannot drift apart. Consecutive rows are required: a successful
-- payment below 100 between the declines breaks the match.
CREATE VIEW card_testing AS
SELECT *
FROM payments_unified
MATCH_RECOGNIZE (
    PARTITION BY user_id
    ORDER BY kafka_ts
    MEASURES
        FIRST(D.kafka_ts)  AS first_decline,
        LAST(A.kafka_ts)   AS approved_at,
        COUNT(D.event_id)  AS declines,
        AVG(D.amount)      AS avg_declined_amount,
        LAST(A.amount)     AS approved_amount
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (D{3,5} A) WITHIN INTERVAL '2' MINUTE
    DEFINE
        D AS status = 'DECLINED',
        A AS status = 'SUCCEEDED' AND amount >= 100
);

EXECUTE STATEMENT SET
BEGIN
INSERT INTO alerts_kafka
SELECT 'CARD_TESTING',
       user_id,
       CAST(first_decline AS STRING),
       CAST(approved_at AS STRING),
       declines,
       avg_declined_amount,
       approved_amount,
       CAST(CURRENT_TIMESTAMP AS STRING)
FROM card_testing;

INSERT INTO fraud_alerts
SELECT user_id,
       CAST(approved_at AS TIMESTAMP(3)),
       CAST(first_decline AS TIMESTAMP(3)),
       declines,
       avg_declined_amount,
       approved_amount,
       CAST(CURRENT_TIMESTAMP AS TIMESTAMP(3))
FROM card_testing;
END;
