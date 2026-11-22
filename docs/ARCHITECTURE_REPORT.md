# Báo cáo kiến trúc - Ecommerce Realtime Analytics

## 1. Tóm tắt

Hệ thống biến log clickstream CSV thành hai sản phẩm dữ liệu chạy song song:

* **Lakehouse (Spark + Delta)** - dữ liệu lịch sử, ACID, time travel, phục vụ phân tích;
* **Fast path (Flink + Postgres)** - chỉ số realtime theo cửa sổ 5 giây và bộ phát hiện
  gian lận chuỗi bằng `MATCH_RECOGNIZE`.

Nguồn sự thật là Oracle với **transactional outbox**, nên event không bị mất khi Kafka
hoặc các job streaming gặp sự cố. Hai đường ống không chia sẻ writer và không chia sẻ
state, nên lỗi ở một bên không ảnh hưởng bên còn lại.

Kết quả đo trên 1.000.000 event: 997.355 event phân tích, 2.645 giao dịch bị từ chối,
Silver 997.355 dòng (không trùng), Gold 154.428 dòng, doanh thu 246.596,28; 12/12 kiểm
tra chất lượng đạt; compaction giảm Silver từ 166 file xuống 1 file; TaskManager bị
dừng vẫn phục hồi từ checkpoint và không ghi trùng.

## 2. Mục tiêu và phạm vi

**Mục tiêu**

1. Mô phỏng luồng thương mại điện tử có giao dịch (order/payment) và outbox nhất quán.
2. Xây lakehouse 3 tầng với chống trùng, quarantine và tổng hợp KPI.
3. Thêm một đường realtime thực sự nhanh (giây) mà không phá lakehouse.
4. Chứng minh khả năng chịu lỗi: dừng TaskManager, phục hồi từ checkpoint, không trùng dữ liệu.
5. Có bộ kiểm thử và quy trình vận hành tái lập được.

**Ngoài phạm vi (Future Work)**: Debezium CDC thay relay polling, MinIO/S3 cho
lakehouse, Schema Registry + Avro, Prometheus, BI nâng cao (Trino/Superset), ML có giám sát.

## 3. Kiến trúc

```text
CSV -> producer -> Oracle (orders, payments, outbox + index pending)
                        | outbox relay (batch 5000, at-least-once)
                        v
                     Kafka
        +---------------+------------------+
        |                                  |
  Spark Structured Streaming           Flink SQL 1.20
  Bronze -> Silver -> Gold (Delta)     job 1: TUMBLE 5s -> Postgres -> Grafana
  quarantine, CDF, MERGE               job 2: MATCH_RECOGNIZE -> Kafka alerts
                                                          -> Postgres fraud_alerts -> Grafana
```

| Thành phần | Vai trò | Công nghệ |
| --- | --- | --- |
| Ingestion | Ghi sự thật giao dịch + outbox | Python, Oracle 26ai Free |
| Transport | Xương sống event, replay theo offset | Kafka 4.2.2 (KRaft, 3 partition/topic) |
| Lakehouse | Lịch sử, ACID, MERGE, time travel | Spark 3.5.8 + Delta 3.3.2 |
| Fast path | Cửa sổ 5 s, CEP chuỗi sự kiện | Flink 1.20.3 + JDBC/Kafka connector |
| Serving realtime | Bảng nhỏ, upsert, đọc nhanh | Postgres 17 |
| Dashboard | Realtime + sức khoẻ hệ thống | Grafana 11.3 (provisioning) |
| Quan sát | Message/offset, job graph, lịch sử batch | Kafdrop, Flink UI, Spark History Server |

### 3.1 Hợp đồng dữ liệu

`ecommerce.events.replay` (mọi event, purchase có thêm trường thanh toán):

```json
{"event_id":"...","event_time":"2019-10-01T00:00:32+00:00","event_type":"purchase",
 "product_id":5779403,"category_id":"...","brand":"...","price":"12.22",
 "user_id":429681830,"user_session":"...","ingestion_time":1792925736.71,
 "quantity":2,"order_id":"...","payment_id":"...","payment_status":"SUCCEEDED"}
```

`ecommerce.payments` (chỉ giao dịch bị từ chối, **không** có price/category/brand):

```json
{"event_id":"...","event_time":"2020-04-01T00:00:02+00:00","event_type":"payment_failed",
 "user_id":4245,"product_id":99112345,"quantity":1,"amount":"19.90",
 "order_id":"...","payment_id":"...","payment_status":"DECLINED"}
```

`ecommerce.alerts` (kết quả CEP): `alert_type`, `user_id`, `first_decline`,
`approved_at`, `declines`, `avg_declined_amount`, `approved_amount`, `detected_at`.

Lưu ý triển khai: `event_time` là ISO-8601 có `T` và `+00:00`, không mili-giây;
`price`/`amount` là **chuỗi** nên mọi job đều phải `CAST` sang `DECIMAL(20,2)`.

### 3.2 Mô hình nhất quán

| Chặng | Ngữ nghĩa | Cơ chế bù |
| --- | --- | --- |
| Oracle -> Kafka | at-least-once | outbox + cập nhật `published_at` sau khi Kafka ack |
| Kafka -> Bronze | đọc offset exactly-once | checkpoint Spark; append có thể lặp |
| Bronze -> Silver | idempotent | `MERGE ON event_id` (đã kiểm chứng: 5.000 message lặp -> 0 dòng mới) |
| Silver -> Gold | idempotent | `MERGE` + CDF, tính lại theo key |
| Kafka -> Flink -> Postgres | state exactly-once, sink at-least-once | checkpoint 10 s + PK upsert |

## 4. Các giai đoạn

| Phase | Nội dung | Trạng thái |
| --- | --- | --- |
| 0 | Outbox, relay batch hoá, index outbox, pin image, `.env.example`, `--decline-rate` | Xong |
| 1 | Flink fast path: 2 Kafka source, union, TUMBLE 5 s, Postgres + Grafana + Kafdrop | Xong |
| 2 | CEP card-testing: `MATCH_RECOGNIZE`, dual sink (Kafka + Postgres), panel Grafana | Xong |
| 3 | Compaction, DQ checks, DLQ export/publish, Spark History Server, Bronze Delta opt-in | Xong |

## 5. Số liệu đo đạc

### 5.1 Backfill 1.000.000 event

| Chỉ số | Giá trị |
| --- | --- |
| Event nạp vào Oracle | 1.000.003 |
| Order (gồm cả bị từ chối) | 52.835 |
| Giao dịch bị từ chối (5% purchase) | 2.645 |
| Message analytics / payments | 997.355 / 2.645 |
| Silver | 997.355 dòng, 997.355 event_id duy nhất, quarantine 0 |
| Silver theo loại | view 419.901, cart 365.975, remove 161.291, purchase 50.188 |
| Gold | 154.428 dòng, 2019-10-01..2019-10-07 |
| Doanh thu | 246.596,28 (AOV 4,91; purchase/view 12,0%) |
| Dung lượng Oracle | ~1,7 GB (1.735 bytes/event) |
| Trần Oracle Free 12 GB | tương đương ~4,5 triệu event an toàn |

### 5.2 Hiệu năng và vận hành

| Chỉ số | Trước | Sau |
| --- | --- | --- |
| Outbox relay | 24 event/s (1 message/flush) | 64+ event/s (batch 5000 + index) |
| Silver active files | 166 file (10-30 s micro-batch) | **1 file** (108 MB) |
| Gold active files | 151 file | **7 file** (1/ngày) |
| Latency realtime | - | avg 8,7 s, max 16,5 s |
| RAM demo (2 Flink job) | - | 6,4 / 11 GB |
| RAM backfill (3 Spark app) | - | ~7,6 / 11 GB |

### 5.3 Kiểm thử

| Bài kiểm thử | Kết quả |
| --- | --- |
| `pytest tests/` | **3 passed in 76,02 s** |
| `scripts/dq_checks.py` | **12/12 PASS** (unique, not-null, price >= 0, type hợp lệ, gold khớp silver, không trùng) |
| Chịu lỗi TaskManager | RUNNING -> RESTARTING -> RUNNING; `rt_payment_minute` 996 dòng/1.739 tx và `fraud_alerts` 7 dòng **không đổi**; PK unique 996/996 và 7/7 |
| Checkpoint | job1 restored=5, completed=762, failed=0; job2 restored=5, completed=761, failed=0 |

## 6. Trade-off

| Quyết định | Lý do | Đánh đổi chấp nhận |
| --- | --- | --- |
| Dual path (Spark + Flink) | Spark micro-batch 10-30 s không đủ cho cảnh báo; Flink 5-9 s | Vận hành 2 engine, +3 GB RAM |
| Flink không ghi Delta | Tránh 2 writer trên cùng bảng; Delta + Flink connector còn non | Dữ liệu realtime không nằm trong lakehouse |
| Postgres làm serving | Đã có sẵn trong compose, upsert theo PK | Không có cache dưới mili-giây (không cần) |
| Row time = Kafka timestamp | Dataset replay mang mốc 2019 | Cửa sổ là ingest-time, không phải event-time |
| JDBC sink `TIMESTAMP(3)` + cast | Connector không hỗ trợ `TIMESTAMP_LTZ` | Phải ép `TZ=UTC` cho container |
| `--decline-rate` mô phỏng | Dataset không có outcome thanh toán | Số liệu decline là giả lập, có khai báo |
| `quantity = 1` | Dataset không có cột quantity | `purchase_count` chính là số lượng bán |
| Bronze mặc định Parquet | Không phá dữ liệu/checkpoint đang có | Delta chỉ bật qua biến môi trường |
| Chế độ thay ca (11 GB) | Không đủ RAM cho cả 2 đường | Lakehouse tĩnh trong lúc demo realtime |
| Kafka 1 broker, RF=1 | Tài nguyên local | Không chịu được mất broker |

## 7. Nhật ký sự cố và cách xử lý

| # | Sự cố | Gốc rễ | Cách xử lý |
| --- | --- | --- | --- |
| 1 | `Failed to find data source: kafka` | 11/14 ivy jar bị 0 byte do tải hỏng | Xoá và tải lại, thêm kiểm tra `zipfile.testzip()` vào `fetch_jars.sh` |
| 2 | Oracle pull `i/o timeout` | DNS ISP trả IP không phục vụ TLS | Sửa DNS cho container (`/etc/docker/daemon.json`), pin image bằng digest |
| 3 | Producer dừng giữa replay | 131 dòng `price` âm, validate fail-fast | Lọc sang `data/clean/`, giữ nguyên line number của 50k event đầu |
| 4 | Relay chỉ 8-16 event/s | outbox full-scan + 1 message/batch | Thêm index `(published_at, created_at)` và `--batch-size 5000` |
| 5 | Pipeline chết ngay sau khi start | Gold checkpoint có commit nhưng bảng Gold bị thiếu | Guardrail phát hiện đúng; dời lakehouse hỏng và chạy lại sạch |
| 6 | Reset Oracle treo hàng giờ | `DELETE` 1M dòng outbox + rollback 1 GB undo | Thêm `reset_oracle_fast.sh` (TRUNCATE); recreate volume khi cần |
| 7 | Flink job RESTARTING liên tục | JDBC connector không hỗ trợ `TIMESTAMP_LTZ` | Sink dùng `TIMESTAMP(3)` + `CAST` + `TZ=UTC` |
| 8 | Grafana không có datasource/dashboard | Compose trỏ `./grafana` sai cấp thư mục | Sửa thành `../grafana/...` |
| 9 | CEP không bắn alert | `mode.sh demo` dừng cả outbox relay | `mode.sh` tự start relay ở chế độ demo |
| 10 | `MATCH_RECOGNIZE` không khớp | 4 event cùng mili-giây nên thứ tự không xác định | Generator chèn gap 0,4 s giữa chuỗi D-D-D-A |
| 11 | Sau reboot Kafka/Flink không lên | Các service không có restart policy | Khôi phục bằng `docker compose up -d` + `mode.sh demo` |

## 8. Runbook

```bash
# A. Backfill
bash scripts/mode.sh backfill
bash scripts/run_pipeline.sh
ECOMMERCE_DATA_DIR=data/clean bash scripts/run_producer.sh \
    --max-events 1000000 --speed 100000 --decline-rate 0.05

# B. Demo realtime + CEP
PYTHON_BIN=/home/quyen/miniforge3/envs/ecommerce/bin/python bash scripts/mode.sh demo
python scripts/gen_demo_traffic.py --rate 5 --decline-pct 20 --card-testing-every 30

# C. Bảo trì
bash scripts/compact.sh 168
spark-submit --packages io.delta:delta-spark_2.12:3.3.2 scripts/dq_checks.py
bash scripts/history_server.sh start

# D. Sau reboot
docker compose up -d oracle kafka postgres
PYTHON_BIN=... bash scripts/mode.sh demo

# E. Reset
bash scripts/reset_kafka.sh (sau khi archive lakehouse)
bash scripts/reset_oracle_fast.sh
```

Dashboard: Grafana 3000 (admin/admin) - Flink UI 8081 - Kafdrop 9000 - History 18080.

## 9. Giả định

1. `price` là giá đơn vị, `quantity = 1` (dataset không có cột quantity).
2. Kết quả thanh toán được mô phỏng theo `--decline-rate`, deterministic theo `event_id`.
3. Doanh thu Gold = giá catalogue tại thời điểm checkout x quantity.
4. `event_id` = `sha256(<đường dẫn tương đối>:<số dòng>)` nên replay cùng file là idempotent.

## 10. Hạn chế và Future Work

* Outbox relay vẫn là polling -> **Debezium + Outbox Event Router**.
* Kafka 1 broker, PLAINTEXT, mật khẩu trong compose -> SASL/TLS, secrets manager.
* Lakehouse trên filesystem local -> **MinIO/S3**; Bronze mặc định Parquet -> chuyển hẳn Delta.
* Chưa có Schema Registry/Avro -> data contract chặt hơn.
* Chưa có Prometheus; lưu ý Spark không dùng consumer group nên phải đo freshness/checkpoint.
* Latency 8,7 s có thể giảm còn ~3-5 s (window 3 s, poll 0,5 s) nếu cần.
* ML fraud cần nhãn; hiện dùng rule/CEP.

## 11. Cách tái lập

```bash
git checkout <branch>
conda activate ecommerce
bash scripts/fetch_jars.sh
bash scripts/mode.sh backfill && bash scripts/run_pipeline.sh     # terminal 1
ECOMMERCE_DATA_DIR=data/clean bash scripts/run_producer.sh --max-events 1000000 \
    --speed 100000 --decline-rate 0.05                             # terminal 2
python -m pytest tests/ -q
bash scripts/compact.sh 168
PYTHON_BIN=$CONDA_PREFIX/bin/python bash scripts/mode.sh demo
```
