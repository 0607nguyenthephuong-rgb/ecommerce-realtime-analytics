# Ecommerce Realtime Analytics — Project Data Flow

**Focus:** Oracle, Kafka, Spark, Flink, PostgreSQL, and Grafana.  

This document follows the implementation at the linked commit. It is a source-code walkthrough; the pipeline was not executed for this document. All diagrams use Mermaid and can be viewed in GitHub's Markdown preview.

## 1. End-to-end flow

The project replays ecommerce activity into **Oracle**, which records accepted inputs, simulated checkout transactions, and messages waiting to be published. An **outbox relay** transfers the committed messages to **Kafka**.

Kafka feeds two independent processing branches:

- **Spark Structured Streaming** builds historical analytics through Bronze, Silver, and Gold.
- **Flink SQL** calculates live payment metrics and detects suspicious payment sequences. It writes serving tables to PostgreSQL and alerts to Kafka. Grafana queries PostgreSQL.

```mermaid
flowchart TD
    CSV["CSV event files"] --> INPUT["CSV replay producer"]
    DEMO["Live demo generator"] --> ORA["Oracle transactions and outbox"]
    INPUT --> ORA
    ORA --> RELAY["Outbox relay"]
    RELAY --> EVENTS["Kafka: ecommerce.events.replay"]
    RELAY --> DECLINES["Kafka: ecommerce.payments"]

    subgraph LAKE["Spark lakehouse"]
        BRONZE["Bronze: raw JSON and Kafka metadata"]
        SILVER["Silver: validated unique events"]
        QUAR["Quarantine: invalid records"]
        GOLD["Gold: daily product metrics"]
        BRONZE --> SILVER
        BRONZE --> QUAR
        SILVER --> GOLD
    end

    subgraph LIVE["Flink live processing"]
        METRICS["Payment metrics: 5-second windows"]
        CEP["CEP: card-testing pattern"]
    end

    EVENTS --> BRONZE
    EVENTS -->|"purchase events"| METRICS
    DECLINES --> METRICS
    EVENTS -->|"purchase events"| CEP
    DECLINES --> CEP
    METRICS --> PG_METRICS["Postgres: rt_payment_minute"]
    CEP --> PG_ALERTS["Postgres: fraud_alerts"]
    CEP --> K_ALERTS["Kafka: ecommerce.alerts"]
    PG_METRICS --> GRAFANA["Grafana dashboard"]
    PG_ALERTS --> GRAFANA
```

**Read the branches as parallel consumers.** Flink receives data directly from Kafka and does not wait for Spark Gold. Spark writes the lakehouse; Flink writes the realtime serving tables. The supplied Grafana dashboard reads PostgreSQL.

The architecture supports both branches, but the supplied `backfill` and `demo` modes alternate them to fit the development machine's memory budget.

## 2. What each component does

| Component | Input | Main responsibility | Output |
| --- | --- | --- | --- |
| CSV replay producer | Chronologically ordered CSV rows | Build events, assign stable IDs, optionally simulate declines | Calls to Oracle transaction processing |
| Oracle | Activity and purchase events | Validate input, prevent duplicate ingestion, store orders/payments, commit an outbox row | Durable business records and pending messages |
| Outbox relay | Unpublished Oracle outbox rows | Publish batches; mark rows published after Kafka acknowledges them | Kafka JSON messages |
| Kafka | Committed events from the relay | Buffer messages and let consumers read independently | Analytics, declined-payment, and alert topics |
| Spark | Analytics topic, then lakehouse files | Preserve raw data, validate, deduplicate, aggregate historical activity | Bronze, Silver, quarantine, Gold |
| Flink | Analytics and declined-payment topics | Compute short-window payment metrics and detect event sequences | PostgreSQL metrics/alerts and Kafka alerts |
| PostgreSQL | Flink JDBC writes | Store queryable results with primary-key upserts | Serving tables and latency view |
| Grafana | PostgreSQL queries | Display payment amounts, decline value ratio, latency, and alerts | Dashboard |

## 3. Input → Oracle → Kafka

### 3.1 Build an input event

[`producer/producer.py`][producer] merges CSV files by `event_time`; each individual file must already be sorted. It creates an event with fields such as `event_type`, `product_id`, `user_id`, `price`, and `user_session`.

The CSV event identifier is:

```text
event_id = SHA256(relative_file_path + ":" + CSV_line_number)
```

Replaying the same file with the same relative path and row positions produces the same IDs. Changing filenames or row positions changes these IDs.

The public dataset has no quantity or payment outcome column. Quantity defaults to **1**. A configured `--decline-rate` generates reproducible simulated outcomes for purchases.

[`scripts/gen_demo_traffic.py`][demo] supplies current-time demonstration events through the same Oracle function. It can also generate a sequence of three declines followed by one successful payment.

### 3.2 Process one Oracle transaction

The central function is `process_event()` in [`ingestion/oracle_payments.py`][oracle].

1. Validate the event's identifiers, type, timestamp, amount, and quantity.
2. Insert the event ID into `payment_ingested_events`. An existing ID returns `duplicate` without repeating the business transaction.
3. Seed `payment_catalog` if the product is new. Later checkouts use the catalogue price already stored in Oracle.
4. For a purchase, create an order, calculate its total, record a simulated payment, and update the order status.
5. Insert the destination topic, message key, and JSON payload into `payment_outbox`.
6. Commit the business changes and outbox row together. An exception rolls the transaction back.

```mermaid
flowchart TD
    INPUT["Input event"] --> VALIDATE{"Valid input?"}
    VALIDATE -->|"No"| REJECT["Reject before publication"]
    VALIDATE -->|"Yes"| SEEN{"Event ID already recorded?"}
    SEEN -->|"Yes"| SKIP["Return duplicate"]
    SEEN -->|"No"| CATALOG["Record ID and seed catalogue"]
    CATALOG --> PURCHASE{"Purchase?"}
    PURCHASE -->|"No"| ACTIVITY["Prepare activity payload"]
    PURCHASE -->|"Yes"| CHECKOUT["Create order and simulated payment"]
    CHECKOUT --> RESULT{"Payment succeeded?"}
    RESULT -->|"Yes"| PAID["PAID order; purchase payload"]
    RESULT -->|"No"| FAILED["PAYMENT_FAILED order; payment_failed payload"]
    ACTIVITY --> OUTBOX["Insert outbox row"]
    PAID --> OUTBOX
    FAILED --> OUTBOX
    OUTBOX --> COMMIT["Commit transaction"]
```

| Oracle table | What it stores |
| --- | --- |
| `payment_ingested_events` | Accepted event IDs and input event types; the ingestion duplicate guard |
| `payment_catalog` | Product prices and descriptive fields |
| `payment_orders` | Purchase orders, quantities, amounts, and status |
| `payment_transactions` | Simulated payment results: `SUCCEEDED` or `DECLINED` |
| `payment_outbox` | JSON payload, destination topic, user-based message key, and publication timestamps |

An activity event such as `view` does not create an order or payment. A declined purchase still creates an order and payment record. Payment processing is simulated; the code does not call an external payment gateway.

### 3.3 Publish the committed outbox

[`producer/oracle_producer.py`][relay] polls rows where `published_at IS NULL`, publishes them to their recorded topics, waits for Kafka acknowledgements, and then updates `published_at` in Oracle.

The message key is the string form of `user_id`. The main launch scripts request batches of **5,000** rows; the standalone relay's argument default is **500**.

This is **at-least-once delivery**: if Kafka accepts a message and the relay crashes before committing the publication marker, the row can be sent again. The outbox preserves a pending message when publication fails, provided the Oracle data remains available.

### 3.4 Exact Kafka routing

| Topic | What Oracle publishes | Consumers in this project |
| --- | --- | --- |
| `ecommerce.events.replay` | `view`, `cart`, `remove_from_cart`, and successful `purchase` events | Spark Bronze; both Flink jobs, which select purchases |
| `ecommerce.payments` | Declined purchases rewritten as `payment_failed`, with `amount` and `payment_status=DECLINED` | Both Flink jobs |
| `ecommerce.alerts` | Flink-generated `CARD_TESTING` alerts | Available for inspection or downstream consumption |

A declined purchase goes to the payments topic **instead of** the analytics topic. Consequently, the default Spark lakehouse contains activity and successful purchases, while Flink combines successful and declined payment attempts.

## 4. Spark: historical analytics

Spark runs three streaming applications. Their default triggers are **10 seconds for Bronze**, **20 seconds for Silver**, and **30 seconds for Gold**. These are scheduling intervals, not a guaranteed end-to-end latency.

```mermaid
flowchart TD
    KAFKA["Analytics topic"] --> RAW["Bronze: preserve raw payload and metadata"]
    RAW --> PARSE["Silver job: parse and normalize"]
    PARSE --> CHECK{"Validation passed?"}
    CHECK -->|"No"| BAD["Quarantine with error reasons"]
    CHECK -->|"Yes"| UNIQUE["Deduplicate and MERGE by event_id"]
    UNIQUE --> SILVER["Silver Delta table"]
    SILVER --> CDF["Change Data Feed: inserted rows"]
    CDF --> KEYS["Find affected date and product keys"]
    KEYS --> RECOMPUTE["Recompute totals from Silver"]
    RECOMPUTE --> GOLD["MERGE Gold daily product metrics"]
```

### 4.1 Bronze: preserve the incoming record

[`streaming/bronze_ingestion.py`][bronze] reads `ecommerce.events.replay` and stores:

- `raw_json` and `kafka_key`;
- Kafka topic, partition, offset, timestamp, and timestamp type;
- `bronze_ingested_at`.

Bronze does not parse the business JSON or deduplicate event IDs. It preserves the incoming representation for later processing and investigation.

**Default format: Parquet.** Setting `ECOMMERCE_BRONZE_FORMAT=delta` enables the optional Delta mode. Silver and Gold use Delta.

### 4.2 Silver: transform, validate, and deduplicate

[`streaming/silver_ingestion.py`][silver] reads Bronze and:

- Parses JSON using an explicit schema.
- Parses original event timestamps and normalizes event types.
- Trims optional strings and casts `price` to `DECIMAL(18,2)`.
- Derives `event_date` and `event_month`.
- Checks JSON validity, required IDs, timestamp, supported event type, and nonnegative price.

Valid rows are deduplicated within each batch and inserted with `MERGE ON event_id`. Matching existing IDs are left unchanged. Silver is partitioned by `event_month` and has Delta Change Data Feed enabled.

Invalid rows retain their raw payload and error reasons in quarantine. Quarantine uses Kafka topic, partition, and offset as its merge key.

**Two validation boundaries exist:** Oracle rejects invalid producer inputs before they reach Kafka; Silver quarantines invalid records that reach Bronze.

### 4.3 Gold: calculate product-day metrics

[`streaming/gold_ingestion.py`][gold] reads Silver's Change Data Feed and selects inserted rows. For every affected `(event_date, product_id)` pair, it reads the current Silver snapshot, recomputes the metrics, and merges the totals into Gold.

| Gold field | Calculation for one product on one date |
| --- | --- |
| `view_count` | Number of view events |
| `cart_count` | Number of cart events |
| `remove_from_cart_count` | Number of cart-removal events |
| `purchase_count` | Number of successful purchase events |
| `purchase_value` | Sum of `price` on successful purchase events |
| `unique_users` | Distinct users across the included event types |
| `gold_updated_at` | Time the Gold row was calculated |

Recomputation replaces totals instead of repeatedly adding batch totals. This makes retrying an affected key safe for the metric values. The current Gold stream processes **inserts**; arbitrary future Silver updates or deletes are not handled by that filter.

### 4.4 Default lakehouse locations

| Dataset | Relative path | Format |
| --- | --- | --- |
| Bronze | `lakehouse/bronze/ecommerce_events` | Parquet; optional Delta |
| Silver | `lakehouse/silver/ecommerce_events_delta` | Delta |
| Quarantine | `lakehouse/quarantine/ecommerce_events_delta` | Delta |
| Gold | `lakehouse/gold/daily_product_metrics` | Delta |

Spark keeps separate checkpoints under `lakehouse/checkpoints/`. The lakehouse root can be changed through `ECOMMERCE_LAKEHOUSE_ROOT`.

## 5. Flink: live payment metrics and fraud patterns

There are **two Flink SQL jobs**. Each reads both Kafka input topics with its own consumer groups. Each selects purchases from the analytics topic and combines them with declines using `UNION ALL`.

```mermaid
flowchart TD
    PURCHASES["Analytics topic: purchases only"] --> METRIC_INPUT["Metrics job: unified payments"]
    DECLINES["Payments topic: declines"] --> METRIC_INPUT
    PURCHASES --> CEP_INPUT["CEP job: unified payments"]
    DECLINES --> CEP_INPUT

    METRIC_INPUT --> WINDOW["5-second TUMBLE by product and status"]
    WINDOW --> METRIC_TABLE["Postgres: rt_payment_minute"]

    CEP_INPUT --> PATTERN["Per-user sequence recognition"]
    PATTERN --> ALERT_TABLE["Postgres: fraud_alerts"]
    PATTERN --> ALERT_TOPIC["Kafka: ecommerce.alerts"]

    METRIC_TABLE --> DASHBOARD["Grafana"]
    ALERT_TABLE --> DASHBOARD
```

### 5.1 Job 1: payment metrics

[`deploy/flink/sql/rt_payment_metrics.sql`][metrics] groups payment attempts by:

- A **5-second tumbling window**;
- `product_id`;
- `status`: `SUCCEEDED` or `DECLINED`.

It produces `tx_count`, `amount_sum`, latest source timestamps, and `emitted_at`, then writes them through JDBC to PostgreSQL.

The serving table's primary key is:

```text
(window_start, product_id, status)
```

**The name `rt_payment_minute` is historical: the SQL currently uses five-second windows.**

### 5.2 Which timestamp controls the dashboard?

Flink uses the **Kafka record timestamp** as its row-time attribute. Its watermarks trail observed record timestamps by two seconds. The original CSV `event_time` can be in 2019, so this choice puts replayed traffic into windows near the time it is published.

Spark Gold groups by the original event's date. Therefore, a replayed 2019 purchase appears under a 2019 date in Gold and under its current Kafka publication time in the live dashboard.

A five-second window does not imply a five-second dashboard delay: window closure depends on watermark progress, followed by sink and dashboard refresh work.

### 5.3 Job 2: sequence-based fraud detection

[`deploy/flink/sql/fraud_cep.sql`][cep] uses `MATCH_RECOGNIZE`:

```text
For the same user:
3–5 consecutive DECLINED payments
followed by a SUCCEEDED payment with amount >= 100
within 2 minutes, ordered by Kafka timestamp.
```

For example, three declines at 10:00:00, 10:00:10, and 10:00:20 followed by a successful payment of 250.00 at 10:00:30 satisfy the rule.

The job writes matching alerts to **two destinations directly**:

| Destination | Purpose |
| --- | --- |
| Kafka `ecommerce.alerts` | JSON alerts available for inspection or further consumers |
| PostgreSQL `fraud_alerts` | Queryable alerts keyed by `(user_id, approved_at)` |

PostgreSQL is written by the Flink job itself; there is no separate alert-topic-to-PostgreSQL consumer in this implementation.

The rule groups by **user ID**, since the input has no card identifier. It detects a suspicious sequence and records an alert; it does not block the Oracle payment or prove fraud.

### 5.4 PostgreSQL → Grafana

[`deploy/postgres/init/01_rt_tables.sql`][postgres] defines the serving tables and `v_rt_latency`. The supplied [dashboard definition][dashboard] queries these objects and refreshes every two seconds.

Its panels show payment value by status, declined value divided by total attempted payment value, a latency statistic, and recent fraud alerts. The decline panel measures **value ratio**, not the fraction of payment attempts declined.

## 6. Follow one successful purchase

Assume a product's stored catalogue price is **19.90**, quantity is **1**, and the simulated payment succeeds.

| Step | What happens to the event |
| --- | --- |
| Producer | Builds a purchase event with its event ID |
| Oracle | Stores a `PAID` order, a `SUCCEEDED` payment for 19.90, and an analytics outbox message |
| Relay | Publishes that message to `ecommerce.events.replay` |
| Spark Bronze | Saves the raw JSON and Kafka metadata |
| Spark Silver | Validates the event and inserts it once by event ID |
| Spark Gold | Adds its effect to the product-day totals: one purchase and 19.90 purchase value |
| Flink metrics | Includes it in the product's successful-payment five-second window |
| Flink CEP | Uses it in sequence matching; 19.90 does not meet the success threshold of 100 |
| PostgreSQL/Grafana | Stores and displays the live metric when the window result is emitted |

If the payment is declined, Oracle instead publishes `payment_failed` with `amount=19.90` to `ecommerce.payments`. Flink records the decline, while the default Spark analytics branch does not receive that event.

### Amount convention in the current code

Oracle puts the **total order amount** into a successful purchase payload's `price`. Spark Gold sums this value directly. Both Flink jobs currently calculate successful amount as `price × quantity`.

These agree for the default quantity of 1. For quantity greater than 1, Flink multiplies the total again. For example, unit price 10 and quantity 2 produce Oracle/Gold value 20 but Flink value 40. This is an existing contract mismatch, not an additional transformation intended by this document. Also, `purchase_count` counts events; it equals units sold only when every quantity is 1.

## 7. Replay, recovery, and execution modes

### 7.1 How duplicates are handled

| Boundary | Implemented behavior |
| --- | --- |
| CSV → Oracle | Stable IDs and the input table's primary key prevent repeating the same accepted event |
| Oracle → Kafka | At-least-once relay; a crash after publication can create another Kafka record for the same event |
| Kafka → Bronze | Checkpoints track processing progress; duplicate business events at different Kafka offsets can still be preserved |
| Bronze → Silver | `MERGE` by event ID prevents duplicate accepted Silver rows |
| Silver → Gold | Recomputes affected keys and replaces totals |
| Flink → PostgreSQL | Primary-key upserts replace rows with the same result key |
| Flink input events | The SQL has no event-ID deduplication before metrics or CEP |

**Result-row upserts do not remove duplicate input events.** A relay duplicate can inflate Flink's counts or influence its pattern matching even when PostgreSQL has unique primary keys.

The [Flink configuration][flinkconf] sets a ten-second checkpoint interval and persistent checkpoint paths. Checkpoints support recovery; the configuration does not establish one atomic exactly-once transaction across Oracle, Kafka, and both output systems.

### 7.2 Starting offsets

| Consumer | Initial behavior without a restored checkpoint |
| --- | --- |
| Spark Bronze | Starts at the earliest available Kafka offsets by default |
| Both Flink jobs | Start at the latest Kafka offsets |

For a live demonstration, start the Flink jobs **before generating new traffic**. A fresh Flink submission is not configured to backfill all older Kafka messages. Restart behavior depends on whether checkpoint state is restored.

### 7.3 The two supplied operating modes

| Mode | Active workload | Entry points |
| --- | --- | --- |
| Backfill | Oracle, relay, Kafka, and Spark lakehouse jobs; Flink dashboard stack is stopped | `scripts/mode.sh backfill`, then `scripts/run_pipeline.sh`; run `scripts/run_producer.sh` in another terminal |
| Demo | Oracle, relay, Kafka, Flink jobs, PostgreSQL, Grafana, and Kafdrop; the pipeline script stops Spark | `scripts/mode.sh demo`, then `scripts/gen_demo_traffic.py` |

`mode.sh backfill` prepares the mode and prints the next commands; it does not itself launch Spark. Demo mode expects the base stack and Oracle schema to be available and Flink connector JARs to be installed.

While Spark is stopped, its lakehouse stays unchanged. It can later resume from checkpoints and consume retained Kafka records. That catch-up requires the needed offsets to remain available.

For installation and full commands, use the [repository README][readme] and [mode script][modes].

## 8. Code reference map

Every reference below is pinned to the reviewed commit.

| Area | Source |
| --- | --- |
| Project overview and operating instructions | [README.md][readme] |
| Existing architectural report | [docs/ARCHITECTURE_REPORT.md][report] |
| CSV ordering, event IDs, replay, and simulated outcomes | [producer/producer.py][producer] |
| Oracle schema, checkout, transaction, and topic selection | [ingestion/oracle_payments.py][oracle] |
| Outbox polling, Kafka acknowledgements, publication markers | [producer/oracle_producer.py][relay] |
| Raw ingestion | [streaming/bronze_ingestion.py][bronze] |
| Parsing, validation, deduplication, and quarantine | [streaming/silver_ingestion.py][silver] |
| Daily aggregation and Gold merge | [streaming/gold_ingestion.py][gold] |
| Live window metrics | [deploy/flink/sql/rt_payment_metrics.sql][metrics] |
| Sequence detection and dual alert outputs | [deploy/flink/sql/fraud_cep.sql][cep] |
| Serving schema and latency view | [deploy/postgres/init/01_rt_tables.sql][postgres] |
| Grafana queries and refresh | [deploy/grafana/dashboards/rt_payments.json][dashboard] |
| Flink checkpoints and restart settings | [deploy/flink/conf/flink-conf.yaml][flinkconf] |
| Spark and relay startup | [scripts/run_pipeline.sh][pipeline] |
| Backfill/demo mode switching | [scripts/mode.sh][modes] |
| Live traffic and sample fraud sequence | [scripts/gen_demo_traffic.py][demo] |

[repo]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics
[commit]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/commit/8027a104963f6594dc10bdf0cbd80483ca20e134
[readme]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/README.md
[report]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/docs/ARCHITECTURE_REPORT.md
[producer]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/producer/producer.py
[oracle]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/ingestion/oracle_payments.py
[relay]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/producer/oracle_producer.py
[bronze]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/streaming/bronze_ingestion.py
[silver]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/streaming/silver_ingestion.py
[gold]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/streaming/gold_ingestion.py
[metrics]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/deploy/flink/sql/rt_payment_metrics.sql
[cep]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/deploy/flink/sql/fraud_cep.sql
[postgres]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/deploy/postgres/init/01_rt_tables.sql
[dashboard]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/deploy/grafana/dashboards/rt_payments.json
[flinkconf]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/deploy/flink/conf/flink-conf.yaml
[pipeline]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/scripts/run_pipeline.sh
[modes]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/scripts/mode.sh
[demo]: https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/blob/8027a104963f6594dc10bdf0cbd80483ca20e134/scripts/gen_demo_traffic.py

