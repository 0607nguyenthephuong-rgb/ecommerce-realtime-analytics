# CHƯƠNG 1. Mặt bằng và chìa khóa cửa hàng (hạ tầng, cấu hình)

| File | Làm gì | Sửa khi |
|---|---|---|
| [`docker-compose.yml`](docker-compose.yml) | Dựng Kafka, PostgreSQL, Oracle; profile `recommendation` thêm Flink JobManager/TaskManager (mount jar `flink-recommendation-1.0.0.jar`) và job một lần `flink-state-init` chown volume checkpoint cho user `flink` | đổi cổng, mật khẩu, image |
| [`.env.example`](.env.example) | Danh sách biến môi trường mẫu (không tự nạp) | thêm biến cấu hình mới |
| [`.gitignore`](.gitignore) | Loại `data/`, `lakehouse/`, `logs/`, `target/`, `__pycache__`… | thêm thư mục không muốn đưa lên Git |
| [`requirements.txt`](requirements.txt) | Thư viện pipeline: `confluent-kafka`, `oracledb` | thêm thư viện cho pipeline |
| [`requirements-recommendation.txt`](requirements-recommendation.txt) | Thư viện gợi ý: FastAPI, uvicorn, psycopg, PyYAML, LightGBM, scikit-learn, numpy | thêm thư viện cho phần gợi ý |
| [`requirements-test.txt`](requirements-test.txt) | Mọi thư viện cần để chạy test: kéo hai file trên và thêm `pytest` | thêm thư viện chỉ dùng cho test |
| [`configs/recommendation.yaml`](configs/recommendation.yaml) | **Bảng núm vặn**: gap session 30', half-life 14 ngày, trọng số view/cart/purchase, ngân sách 5 nguồn ứng viên, tham số LightGBM, giới hạn RAM | chỉnh hành vi gợi ý mà không đụng code |
| [`deploy/postgres/init/01_rt_tables.sql`](deploy/postgres/init/01_rt_tables.sql) | Bảng cho Flink SQL: `rt_payment_minute`, `fraud_alerts` | đổi cột metrics/gian lận |
| [`deploy/postgres/init/02_recommendation_tables.sql`](deploy/postgres/init/02_recommendation_tables.sql) | **Toàn bộ bảng `reco_*`** (control, session, profile, product, neighbors, trending, offsets, model registry…) | thêm/đổi cột bảng gợi ý |
| [`scripts/setup_recommendation.sh`](scripts/setup_recommendation.sh) | Bật Postgres + Kafka, áp file SQL 02, tạo 4 topic `ecommerce.reco.*` | đổi retention, partition topic |
| [`scripts/init_rt_tables.sh`](scripts/init_rt_tables.sh) | Tạo bảng realtime (SQL 01) trong container Postgres | |
| [`scripts/fetch_jars.sh`](scripts/fetch_jars.sh) | Tải 3 jar cho Flink (Kafka, JDBC, PostgreSQL) | nâng phiên bản connector |

# CHƯƠNG 2. Nguyên liệu: dữ liệu khách hàng đi vào bằng cách nào

Có 3 cách đưa sự kiện vào: phát lại CSV vào Oracle, phát lại CSV thẳng vào Kafka, hoặc website gọi API.

| File | Làm gì | Sửa khi |
|---|---|---|
| [`examples/checkout_sample.csv`](examples/checkout_sample.csv) | CSV mẫu 3 dòng để thử wiring | đổi dữ liệu thử |
| [`ingestion/csv_events.py`](ingestion/csv_events.py) | Phần đọc CSV dùng chung cho cả hai đường phát lại: trộn nhiều file theo thời gian, tạo `event_id = sha256(file:dòng)`, dựng event | đổi định dạng event/ID (sửa một chỗ, cả hai đường cùng đổi) |
| [`producer/producer.py`](producer/producer.py) | Phát CSV vào Oracle; thêm kết quả thanh toán mô phỏng (`--decline-rate`) | đổi luật mô phỏng thanh toán |
| [`scripts/run_producer.sh`](scripts/run_producer.sh) | Chạy `producer.py` (CSV → Oracle), loại tháng train | đổi tham số replay |
| [`scripts/run_stream_after_training.sh`](scripts/run_stream_after_training.sh) | Bọc `run_producer.sh`, ép luôn loại tháng huấn luyện kể cả khi biến môi trường đặt 0 | |
| [`scripts/replay_csv_to_kafka.py`](scripts/replay_csv_to_kafka.py) | Phát CSV **thẳng vào Kafka** (bỏ Oracle), có `--speed` | đổi cách giả lập khách |
| [`scripts/run_online_producer.sh`](scripts/run_online_producer.sh) | Bọc `replay_csv_to_kafka.py`, tự loại CSV tháng đầu | |
| [`scripts/gen_demo_traffic.py`](scripts/gen_demo_traffic.py) | Sinh traffic demo qua Oracle outbox (`--decline-pct`, `--card-testing-every`) cho Flink/Grafana | đổi kịch bản demo |
| [`scripts/prepare_training_month.py`](scripts/prepare_training_month.py) | Chọn CSV sớm nhất, lấy mẫu **nguyên session** (mặc định 12.000 event, trần 100.000), ghi JSONL + manifest | đổi cách lấy mẫu train |
| [`scripts/prepare_first_month_training.sh`](scripts/prepare_first_month_training.sh) | Bọc `prepare_training_month.py` (`RECO_TRAINING_MAX_EVENTS`) | |

# CHƯƠNG 3. Sổ cái và hộp thư đi: Oracle (đường legacy)

Mọi đơn hàng/thanh toán được ghi vào Oracle trước, kèm một dòng "hộp thư đi" (outbox) trong cùng transaction. Một người đưa thư (relay) sau đó mới gửi lên Kafka.

| File | Làm gì | Sửa khi |
|---|---|---|
| [`ingestion/oracle_payments.py`](ingestion/oracle_payments.py) | Tạo 5 bảng (ingested_events, catalog, orders, transactions, outbox + chỉ mục pending); `validate_event`; `process_event`. Catalog cố định giá dương đầu tiên (giá 0 chỉ là chỗ giữ chỗ). Mật khẩu/DSN mặc định khai báo một lần ở đầu file | đổi luật thanh toán/từ chối, luật giá |
| [`producer/oracle_producer.py`](producer/oracle_producer.py) | Relay: lấy outbox `FOR UPDATE SKIP LOCKED`, gửi Kafka, đánh dấu `published_at` (UPDATE chia khúc 900 dòng vì giới hạn IN của Oracle); tự thử lại khi lỗi tạm thời (`--max-retries`, mặc định 10) | đổi batch, tốc độ polling, số lần thử lại |
| [`scripts/init_oracle_payments.sh`](scripts/init_oracle_payments.sh) | Khởi tạo schema Oracle | |
| [`scripts/reset_oracle.sh`](scripts/reset_oracle.sh) | Xóa dữ liệu Oracle từng dòng (chậm, an toàn) | |
| [`scripts/reset_oracle_fast.sh`](scripts/reset_oracle_fast.sh) | Xóa nhanh bằng TRUNCATE (tắt khóa ngoại → truncate → bật lại; lỗi SQL thì thoát mã khác 0). Chưa chạy thử trên Oracle thật | |
| [`scripts/reset_kafka.sh`](scripts/reset_kafka.sh) | Xóa/tạo lại topic analytics và payments, xóa luôn các consumer group của dự án; từ chối chạy nếu lakehouse còn dữ liệu | |
| [`tests/test_oracle_payments.py`](tests/test_oracle_payments.py) | Kiểm tra số tiền checkout, từ chối, idempotency, luật giá 0 trên Oracle thật (pytest tự bỏ qua nếu không có Oracle) | |
| [`tests/test_oracle_units.py`](tests/test_oracle_units.py) | Test không cần Oracle: `validate_event`, chia khúc outbox, vòng thử lại của relay | |

# CHƯƠNG 4. Kho hàng 3 tầng: Spark (Bronze → Silver → Gold)

| File | Làm gì | Sửa khi |
|---|---|---|
| [`streaming/bronze_ingestion.py`](streaming/bronze_ingestion.py) | Kafka → tầng thô (Parquet, hoặc Delta nếu bật) kèm topic/partition/offset | đổi nơi/định dạng lưu thô |
| [`streaming/silver_ingestion.py`](streaming/silver_ingestion.py) | Parse, kiểm tra từng trường, `dropDuplicates(event_id)`, `MERGE` vào Delta (bật CDF); dòng lỗi → quarantine | đổi luật hợp lệ/khử trùng |
| [`streaming/gold_ingestion.py`](streaming/gold_ingestion.py) | Gộp theo ngày × sản phẩm: view/cart/purchase, `unique_users`, doanh thu (chỉ đọc các phân vùng tháng liên quan; `purchase_value` = tổng `price`, đúng nghĩa doanh thu khi quantity = 1) | thêm chỉ số tổng hợp |
| [`scripts/run_pipeline.sh`](scripts/run_pipeline.sh) | Chạy cả 3 job Spark (+ relay Oracle nếu không ở chế độ direct) | đổi trigger, bộ nhớ Spark |
| [`scripts/run_online_pipeline.sh`](scripts/run_online_pipeline.sh) | Như trên nhưng đường Kafka trực tiếp, tắt Oracle cho đỡ RAM | |
| [`scripts/compact.sh`](scripts/compact.sh) | Gộp file nhỏ, xóa phiên bản cũ của Delta (mặc định giữ 7 ngày; dưới 168 giờ bị từ chối trừ khi đặt `ECOMMERCE_ALLOW_SHORT_RETENTION=1`) | |
| [`scripts/compact_job.py`](scripts/compact_job.py) | Job Spark thực thi việc trên (OPTIMIZE/VACUUM) cho Silver, Gold và quarantine | |
| [`scripts/dq_checks.py`](scripts/dq_checks.py) | Kiểm tra chất lượng lakehouse (có đối chiếu Bronze→Silver, tỉ lệ quarantine, `--wait-seconds` cho Gold đuổi kịp Silver), lỗi thì thoát mã 1 | thêm quy tắc chất lượng |
| [`scripts/replay_quarantine.py`](scripts/replay_quarantine.py) | Xem thống kê, xuất (đọc dần, không nạp hết vào RAM), phát lại các dòng bị cách ly | |
| [`scripts/history_server.sh`](scripts/history_server.sh) | Bật Spark History Server để xem các batch (tự tìm Spark trong /opt/spark hoặc gói pyspark của venv) | |
| [`notebooks/inspect_lakehouse.ipynb`](notebooks/inspect_lakehouse.ipynb) | Notebook chỉ-đọc xem Bronze/Silver/Gold (12 cell) | |
| [`tests/conftest.py`](tests/conftest.py) | Chuẩn bị Spark + Delta cho pytest | |
| [`tests/test_silver_pipeline.py`](tests/test_silver_pipeline.py) | Kiểm tra parse Silver và ghi an toàn khi retry | |
| [`tests/test_gold_pipeline.py`](tests/test_gold_pipeline.py) | Kiểm tra gộp Gold, xử lý thay đổi, retry | |
| [`tests/test_pipeline_scripts.py`](tests/test_pipeline_scripts.py) | Bọc 3 test trên để `pytest tests/` chạy một lượt | |

# CHƯƠNG 5. Giám khảo đi học: huấn luyện mô hình xếp hạng

Tua lại tháng cũ, tại mỗi thời điểm chỉ dùng thông tin trước đó, hỏi "24 giờ sau khách mua gì", rồi cho LightGBM học.

| File | Làm gì | Sửa khi |
|---|---|---|
| [`recommendation/__init__.py`](recommendation/__init__.py) | Đánh dấu thư mục là package | không cần |
| [`recommendation/config.py`](recommendation/config.py) | Nạp YAML cấu hình, có hash phiên bản | đổi cách nạp config |
| [`recommendation/contracts.py`](recommendation/contracts.py) | Kiểu dữ liệu chung `Event`, `Candidate`, `Query` | thêm trường cho event/query |
| [`recommendation/time_utils.py`](recommendation/time_utils.py) | Cửa sổ ngày UTC, hàm decay, khóa ổn định | đổi quy ước thời gian |
| [`recommendation/session_reference.py`](recommendation/session_reference.py) | `Session` và `sessionize` chuẩn (gap 30 phút) cho batch/replay | đổi định nghĩa session |
| [`recommendation/profile_math.py`](recommendation/profile_math.py) | Điều kiện eligible, affinity có decay, kênh giá mua/duyệt (có co giãn về trung bình quần thể `shrink_price`), thống kê mua lặp | đổi công thức profile |
| [`recommendation/covisitation.py`](recommendation/covisitation.py) | Cặp sản phẩm cùng session, chỉ mục láng giềng (half-life 7 ngày) | đổi cách tính "hay xem cùng" |
| [`recommendation/candidate_policy.py`](recommendation/candidate_policy.py) | Quy tắc chấm điểm ứng viên **dùng chung** cho replay (train) và Postgres (phục vụ): co-visit giảm theo vị trí, top 5 category/brand, trọng số trending, popularity 7 ngày | đổi cách chấm ứng viên (sửa một chỗ, hai phía cùng đổi) |
| [`recommendation/retrieval.py`](recommendation/retrieval.py) | Chính sách gom ≤200 ứng viên từ 5 nguồn, RRF `1/(60+rank)` | đổi ngân sách/quy tắc gom |
| [`recommendation/feature_schema.py`](recommendation/feature_schema.py) | Danh sách **58 feature** có thứ tự + hash schema | thêm/bớt feature (phải train lại) |
| [`recommendation/features.py`](recommendation/features.py) | Tính 58 giá trị feature cho từng ứng viên | đổi cách tính feature |
| [`recommendation/stores/__init__.py`](recommendation/stores/__init__.py) | Đánh dấu package | không cần |
| [`recommendation/stores/base.py`](recommendation/stores/base.py) | Giao diện `CandidateStore` mà retrieval/features cần | |
| [`recommendation/stores/replay.py`](recommendation/stores/replay.py) | Kho trong bộ nhớ cho replay, chỉ thấy event trước cutoff; tính cả bộ đếm sản phẩm (views/carts/purchases 1-7-30 ngày, tuổi) y như bundle Spark | |
| [`recommendation/replay.py`](recommendation/replay.py) | Tái dựng query + ứng viên + feature theo từng thời điểm; tìm trước mọi query khả dĩ rồi lấy mẫu ổn định tối đa 5.000 (`RECO_REPLAY_QUERIES` đổi số này), in tiến trình, trả kết quả từng query một; chỉ mục láng giềng dựng một lần mỗi ngày | |
| [`recommendation/labels.py`](recommendation/labels.py) | Gán nhãn theo bậc trong 24h (mua = 2, chỉ thêm giỏ = 1, không = 0), đánh dấu censored, chia train/val/test theo thời gian | đổi horizon/cách chia |
| [`recommendation/dataset.py`](recommendation/dataset.py) | Tạo và chốt nhãn bộ dữ liệu tham chiếu (cap 100.000 event) | |
| [`recommendation/train.py`](recommendation/train.py) | Huấn luyện LambdaRank, in bảng tiến trình theo từng epoch (stderr), lưu model + manifest + `training_log.json` + SHA-256, tải model có kiểm checksum | đổi hyper-parameter, kiểm tra model |
| [`recommendation/evaluate.py`](recommendation/evaluate.py) | Tính Recall@k, NDCG@k, độ phủ của bước lấy ứng viên | thêm chỉ số đánh giá |
| [`recommendation/demo_routes.py`](recommendation/demo_routes.py) | 3 endpoint phụ cho UI: người dùng mẫu (chỉ người có ≥1 phiên), trạng thái người dùng, thông tin sản phẩm | đổi dữ liệu UI cần |
| [`ui/app.py`](ui/app.py), [`ui/realtime.py`](ui/realtime.py), [`ui/system.py`](ui/system.py), [`ui/control.py`](ui/control.py) | Ứng dụng demo cổng 8088: truy vấn realtime, trạng thái thành phần (xanh/vàng tắt có chủ đích/đỏ, có kiểm tra bundle), báo cáo mô hình, thống kê lakehouse, bảng giao dịch mô phỏng, xóa lịch sử và proxy sang API gợi ý | thêm trang hoặc chỉ số demo |
| [`ui/static/index.html`](ui/static/index.html), [`style.css`](ui/static/style.css), [`core.js`](ui/static/core.js) | Khung trang, thanh điều hướng, giao diện sáng/tối, hàm dùng chung (biểu đồ SVG, bảng, gọi API, tự làm mới) | đổi bố cục, màu, biểu đồ chung |
| [`ui/static/overview.js`](ui/static/overview.js), [`realtime.js`](ui/static/realtime.js), [`reco.js`](ui/static/reco.js), [`model.js`](ui/static/model.js), [`data.js`](ui/static/data.js) | Từng trang: sơ đồ kiến trúc có trạng thái, Luồng 1 (bảng giao dịch mô phỏng, biểu đồ), Luồng 2 (khách quen/khách mới, thẻ sản phẩm, lý do gợi ý, so sánh), kết quả mô hình, dữ liệu và vận hành | đổi nội dung một trang |
| [`ui/requirements-ui.txt`](ui/requirements-ui.txt), [`ui/README.md`](ui/README.md), [`ui/__init__.py`](ui/__init__.py) | Thư viện riêng của UI, cách chạy, gói Python | đổi cách chạy UI |
| [`recommendation/calibration.py`](recommendation/calibration.py) | Đổi điểm xếp hạng thành xác suất (Platt), bảng độ tin cậy và bảng ngưỡng; API dùng để lọc `min_probability` | đổi cách hiệu chuẩn, thêm ngưỡng thử |
| [`scripts/load_sample_to_silver.py`](scripts/load_sample_to_silver.py) | Ghi mẫu huấn luyện offline vào bảng Silver cục bộ để chạy backfill/materialize không cần Kafka và Spark streaming; không ghi đè Silver có sẵn | đổi nguồn dữ liệu mẫu |
| [`scripts/train_recommendation_model.py`](scripts/train_recommendation_model.py) | Chạy chuỗi dataset → train → đánh giá → (kích hoạt) | |
| [`scripts/train_first_month_model.sh`](scripts/train_first_month_model.sh) | Train từ JSONL tháng đầu; `RECO_ACTIVATE_MODEL=1` để kích hoạt | |
| [`scripts/retrain_recommendation_month.sh`](scripts/retrain_recommendation_month.sh) | Train lại từ một CSV tháng bất kỳ | |
| [`tests/recommendation/test_reference.py`](tests/recommendation/test_reference.py) | Kiểm tra replay, sessionization, rò rỉ tương lai | |
| [`tests/recommendation/test_training_month.py`](tests/recommendation/test_training_month.py) | Kiểm tra `prepare_training_month.py` | |
| [`tests/recommendation/test_candidate_parity.py`](tests/recommendation/test_candidate_parity.py) | 4 test: replay và Postgres chấm ứng viên giống nhau | |
| [`tests/recommendation/test_replay_sampling.py`](tests/recommendation/test_replay_sampling.py) | 4 test: lấy mẫu thay vì lỗi khi vượt giới hạn, cửa sổ thời gian, sinh từng query, ghi dataset nguyên tử | |
| [`tests/recommendation/test_evaluate_groups.py`](tests/recommendation/test_evaluate_groups.py) | 1 test: báo cáo đánh giá có baseline, độ phủ và tách nhóm user đủ/chưa đủ điều kiện | |
| [`tests/recommendation/test_calibration.py`](tests/recommendation/test_calibration.py) | Kiểm tra hiệu chuẩn Platt, bảng độ tin cậy và bảng ngưỡng | |
| [`tests/recommendation/test_demo_routes.py`](tests/recommendation/test_demo_routes.py) | Kiểm tra hàm chọn top danh mục/hãng của endpoint demo | |
| [`tests/test_ui_demo.py`](tests/test_ui_demo.py) | 17 test UI: trang tĩnh, proxy, tạo/chạy mô phỏng, chia khoảng thời gian, xóa lịch sử | |
| [`tests/recommendation/test_training_log.py`](tests/recommendation/test_training_log.py) | 2 test: bảng tiến trình, `training_log.json`, label_gain phải đủ bậc | |
| [`tests/recommendation/test_price_shrinkage.py`](tests/recommendation/test_price_shrinkage.py) | 4 test co giãn giá về quần thể | |
| [`tests/recommendation/test_config_sync.py`](tests/recommendation/test_config_sync.py) | Báo lỗi nếu gap/lateness/chu kỳ snapshot trong `SessionOperator.java` lệch với `configs/recommendation.yaml` | đổi tham số session ở Python hoặc Flink |

# CHƯƠNG 6. Nhập hàng lên kệ: dựng "gói dữ liệu" phục vụ

Có hai cách: nhanh (không Spark) và đầy đủ (Spark).

| File | Làm gì | Sửa khi |
|---|---|---|
| [`recommendation/simple_bootstrap.py`](recommendation/simple_bootstrap.py) | **Cách nhanh**: từ JSONL dựng sản phẩm (đếm view/cart/purchase theo cửa sổ 1/7/30 ngày tính ngược từ sự kiện cuối), trending, neighbors, candidate theo category/brand, profile → PostgreSQL. Đơn giản hơn đường Spark: mọi user có sự kiện đều "eligible", không có đặc trưng giá/mua lại; chạy sẽ thay toàn bộ catalogue kể cả `reco_rt_trending*` | đổi cách nạp catalogue ban đầu |
| [`scripts/train_simple_recommendation.sh`](scripts/train_simple_recommendation.sh) | Lệnh một-phát: chuẩn bị → setup → train → bootstrap | |
| [`recommendation/batch/__init__.py`](recommendation/batch/__init__.py) | Đánh dấu package | không cần |
| [`recommendation/batch/runner.py`](recommendation/batch/runner.py) | **Cách đầy đủ**: Spark dựng bundle từ Silver cố định (session, profile, thống kê) | đổi feature batch |
| [`recommendation/batch/incremental.py`](recommendation/batch/incremental.py) | Làm mới tăng dần bằng CDF, chỉ tính lại user/sản phẩm bị ảnh hưởng | |
| [`recommendation/batch/profiles.py`](recommendation/batch/profiles.py) | Khung Spark cho affinity (decay) và giá | |
| [`recommendation/batch/index.py`](recommendation/batch/index.py) | Dựng chỉ mục láng giềng bất biến từ bundle | |
| [`recommendation/materialize.py`](recommendation/materialize.py) | Đẩy 1 bundle vào PostgreSQL trong **một transaction**; sau khi đổi con trỏ active chỉ giữ bản active + 1 bản trước của neighbors và bundle trending; co giãn giá về quần thể; lưu 3 bản hồ sơ trước vào `reco_user_profile_history` | |
| [`scripts/benchmark_refresh.py`](scripts/benchmark_refresh.py) | Đo backfill và refresh gia tăng trên Silver giả (thời gian, dung lượng từng bảng) | đổi quy mô đo |
| [`recommendation/scheduler.py`](recommendation/scheduler.py) | Làm mới theo giờ, chỉ tiến theo frontier người vận hành xác nhận; còn tồn đọng thì làm liên tục không ngủ, lỗi thì thử lại tăng dần (tối đa 5 lần) | đổi lịch |
| [`recommendation/cli.py`](recommendation/cli.py) | Cửa vào dòng lệnh (`python -m recommendation.cli`): inspect, backfill, refresh, build-index, materialize, serve, schedule… | thêm lệnh vận hành |
| [`scripts/monthly_recommendation_refresh.sh`](scripts/monthly_recommendation_refresh.sh) | Refresh → build-index → materialize → retrain theo tháng | |
| [`tests/recommendation/test_simple_bootstrap.py`](tests/recommendation/test_simple_bootstrap.py) | Bộ đếm sản phẩm của cách nhanh phải cộng dồn và đúng cửa sổ ngày | |
| [`tests/recommendation/test_scheduler.py`](tests/recommendation/test_scheduler.py) | Scheduler không ngủ khi còn tồn đọng, thử lại khi lỗi, báo lỗi CLI rõ ràng | |
| [`tests/recommendation/test_incremental.py`](tests/recommendation/test_incremental.py) | Kiểm tra làm mới tăng dần == tính lại toàn bộ (cần Delta) | |
| [`tests/recommendation/test_spark_semantics.py`](tests/recommendation/test_spark_semantics.py) | Spark phải khớp định nghĩa session chuẩn | |

# CHƯƠNG 7. Quầy phục vụ: khách bấm là gợi ý

| File | Làm gì | Sửa khi |
|---|---|---|
| [`recommendation/api.py`](recommendation/api.py) | FastAPI: nhận sự kiện (`POST /v1/events`, tôn trọng `recommendation_limit`), `apply_online_event` ghi sổ chống trùng + session + profile trong **một transaction** (gửi lại cùng event_id không đếm đôi), **sinh gợi ý** (xác suất đã hiệu chuẩn, lọc `min_probability`, giải thích SHAP, `candidate_count`/`source_counts`), endpoint đọc/health | đổi API, logic session/profile online |
| [`recommendation/online_consumer.py`](recommendation/online_consumer.py) | Worker Kafka: bỏ qua tin hỏng (ghi log), thử lại lỗi tạm thời, commit offset theo lô (50 event hoặc khi rảnh), dọn profile mỗi 100 event | đổi thứ tự xử lý, cỡ lô |
| [`recommendation/stores/postgres.py`](recommendation/stores/postgres.py) | Kho PostgreSQL cho retrieval/feature (5 nguồn ứng viên) | đổi truy vấn lấy ứng viên |
| [`scripts/run_simple_recommendation.sh`](scripts/run_simple_recommendation.sh) | Bật/tắt worker + API (simple mode); tự khởi động lại phần đang thiếu, chờ API trả lời mới báo thành công | |
| [`scripts/run_recommendation.sh`](scripts/run_recommendation.sh) | Chế độ nâng cao: `build`, `setup`, `start-online`, `status`, `stop-online` | |
| [`recommendation/benchmark.py`](recommendation/benchmark.py) | Đo độ trễ API (p50/p95…) | |
| [`scripts/benchmark_recommendation.sh`](scripts/benchmark_recommendation.sh) | Bọc benchmark, ghi `logs/reco_benchmark.json` | |
| [`scripts/smoke_recommendation.sh`](scripts/smoke_recommendation.sh) | Thử nhanh trên cụm PostgreSQL tạm, không đụng dữ liệu thật | |
| [`tests/recommendation/test_online_events.py`](tests/recommendation/test_online_events.py) | Kiểm tra API/validation với Kafka giả (giá âm, chuỗi trống, `recommendation_limit`) | |
| [`tests/recommendation/test_online_consumer.py`](tests/recommendation/test_online_consumer.py) | Worker: tin hỏng bị bỏ qua, thử lại, cỡ kết quả | |
| [`tests/recommendation/test_online_apply.py`](tests/recommendation/test_online_apply.py) | Gửi lại event không đếm đôi, đếm đúng số session; cần `RECO_TEST_POSTGRES_DSN` | |
| [`tests/recommendation/test_online_retention.py`](tests/recommendation/test_online_retention.py) | Kiểm tra việc dọn dữ liệu cũ của sổ chống trùng; chạy khi có `RECO_TEST_POSTGRES_DSN` (Postgres dùng-một-lần) | đổi chính sách giữ dữ liệu |
| [`tests/recommendation/smoke_e2e.py`](tests/recommendation/smoke_e2e.py) | Thử khép kín: bundle → index → PG → API → nạp lại model | |

# CHƯƠNG 8. Người trực ca đêm: Flink SQL, Grafana (thanh toán realtime, gian lận)

| File | Làm gì | Sửa khi |
|---|---|---|
| [`deploy/flink/sql/rt_payment_metrics.sql`](deploy/flink/sql/rt_payment_metrics.sql) | Cửa sổ TUMBLE 5 giây, gộp purchase + declined → `rt_payment_minute` (số tiền: nếu có `checkout_unit_price` thì `price` đã là tổng đơn, không nhân thêm quantity) | đổi cửa sổ/chỉ số |
| [`deploy/flink/sql/fraud_cep.sql`](deploy/flink/sql/fraud_cep.sql) | `MATCH_RECOGNIZE`: 3–5 declined liên tiếp rồi 1 succeeded ≥100 trong 2 phút; mẫu khai báo một lần trong view `card_testing`, hai sink dùng chung | đổi luật gian lận |
| [`deploy/flink/conf/flink-conf.yaml`](deploy/flink/conf/flink-conf.yaml) | Bộ nhớ, slot, đường checkpoint của Flink, cờ `--add-opens` cho Java 17 (cần cho job DataStream) | |
| [`deploy/flink/docker-compose.flink.yml`](deploy/flink/docker-compose.flink.yml) | Dịch vụ Flink + Grafana + Kafdrop cho đường nhanh | |
| [`deploy/flink/README.md`](deploy/flink/README.md) | Hướng dẫn Phase 1 (backfill/demo, kiểm tra, xử lý lỗi) | |
| [`deploy/flink/jars/README.md`](deploy/flink/jars/README.md) | Giải thích 3 jar cần tải, vì sao không mount cả thư mục | |
| [`deploy/grafana/dashboards/rt_payments.json`](deploy/grafana/dashboards/rt_payments.json) | Bảng điều khiển Grafana "Realtime payments" | |
| [`deploy/grafana/provisioning/dashboards/dashboards.yml`](deploy/grafana/provisioning/dashboards/dashboards.yml) | Cho Grafana tự nạp dashboard | |
| [`deploy/grafana/provisioning/datasources/postgres.yml`](deploy/grafana/provisioning/datasources/postgres.yml) | Khai báo nguồn dữ liệu PostgreSQL cho Grafana | |
| [`scripts/render_flink_sql.py`](scripts/render_flink_sql.py) | Điền `ECOMMERCE_TOPIC`, `ECOMMERCE_PAYMENTS_TOPIC`, `ECOMMERCE_POSTGRES_PASSWORD` vào file SQL lúc nộp | thêm tham số SQL |
| [`scripts/prune_rt_tables.sh`](scripts/prune_rt_tables.sh) | Xóa dòng cũ của `rt_payment_minute` (mặc định giữ 24 giờ) | đổi chính sách giữ |
| [`tests/test_flink_sql_render.py`](tests/test_flink_sql_render.py) | Kiểm tra việc điền tham số vào SQL | |
| [`scripts/flink_submit.sh`](scripts/flink_submit.sh) | Nộp job qua Flink SQL client: bỏ qua job đang chạy, tạo topic còn thiếu, điền topic/mật khẩu từ biến môi trường | |
| [`scripts/mode.sh`](scripts/mode.sh) | Chuyển chế độ `backfill`/`demo`/`status` (không chạy Spark và Flink cùng lúc trên 11 GB) | |

# CHƯƠNG 9. Nhân viên Java: `flink-recommendation` (session và trending realtime)

| File | Làm gì | Sửa khi |
|---|---|---|
| [`flink-recommendation/pom.xml`](flink-recommendation/pom.xml) | Maven: Flink 1.20.3, connector Kafka dạng shaded (provided, dùng chung bản trong `/opt/flink/lib`), RocksDB, Jackson ghim 2.17.2 cả 3 module, JUnit, shade tạo jar | đổi phiên bản/thư viện |
| [`flink-recommendation/src/main/java/ecommerce/recommendation/RecommendationJob.java`](flink-recommendation/src/main/java/ecommerce/recommendation/RecommendationJob.java) | Điểm vào: Kafka source, parse, watermark 5 phút, nối các operator, sink 2 topic `ecommerce.reco.session_snapshots` / `trending_snapshots` (sự kiện muộn/không hợp lệ chỉ ghi log, không còn topic `closed_sessions`/`late_events`) | đổi đường đi dữ liệu |
| [`flink-recommendation/src/main/java/ecommerce/recommendation/RawRecord.java`](flink-recommendation/src/main/java/ecommerce/recommendation/RawRecord.java) | Bản ghi thô (nội dung + topic/partition/offset) | |
| [`flink-recommendation/src/main/java/ecommerce/recommendation/EventData.java`](flink-recommendation/src/main/java/ecommerce/recommendation/EventData.java) | Parse và kiểm tra JSON event; nhận giờ ISO-8601 và dạng CSV `yyyy-MM-dd HH:mm:ss UTC`; danh mục = `category_id`, thiếu thì `category_code` (khớp phía Python) | đổi trường event |
| [`flink-recommendation/src/main/java/ecommerce/recommendation/SessionOperator.java`](flink-recommendation/src/main/java/ecommerce/recommendation/SessionOperator.java) | Session có thể sửa theo user: gap 30', lateness 5', snapshot 5s, tombstone; mỗi phút gộp một timer đóng phiên, đường nhanh khi sự kiện nối tiếp phiên mới nhất (không sắp xếp lại buffer) | đổi luật session |
| [`flink-recommendation/src/main/java/ecommerce/recommendation/TrendingOperator.java`](flink-recommendation/src/main/java/ecommerce/recommendation/TrendingOperator.java) | Bucket phút, top 50 trong 60 phút (global và theo category) | đổi cửa sổ/trọng số |
| [`flink-recommendation/src/test/java/ecommerce/recommendation/SessionOperatorTest.java`](flink-recommendation/src/test/java/ecommerce/recommendation/SessionOperatorTest.java) | 4 test: biên 30 phút, event muộn bắc cầu 2 session, gộp timer theo phút, điều kiện đường nhanh | |
| [`flink-recommendation/src/test/java/ecommerce/recommendation/EventDataTest.java`](flink-recommendation/src/test/java/ecommerce/recommendation/EventDataTest.java) | 3 test: hai định dạng giờ, khóa danh mục, loại sự kiện sai | |
| [`recommendation/projection_consumer.py`](recommendation/projection_consumer.py) | Đọc `session_snapshots`/`trending_snapshots` → upsert vào `reco_rt_session`, `reco_rt_trending`; tin hỏng/thiếu trường bị bỏ qua có log, mất kết nối Postgres thì nối lại và thử lại, epoch lớn hơn epoch đang chạy thì chờ | [`tests/recommendation/test_projection_consumer.py`](tests/recommendation/test_projection_consumer.py) |

# CHƯƠNG 10. Sổ tay và tài liệu

| File | Làm gì |
|---|---|
| [`README.md`](README.md) | Hướng dẫn chính: simple mode, cách hoạt động, pipeline đầy đủ |
| [`ECOMMERCE_PROJECT_FLOW.md`](ECOMMERCE_PROJECT_FLOW.md) | Luồng dữ liệu Oracle/Kafka/Spark/Flink, có sơ đồ Mermaid và bản đồ code |
| [`docs/ARCHITECTURE_REPORT.md`](docs/ARCHITECTURE_REPORT.md) | Báo cáo kiến trúc: mục tiêu, phase, đo đạc, đánh đổi, nhật ký sự cố, runbook |
| [`docs/RECOMMENDATION_RUNBOOK.md`](docs/RECOMMENDATION_RUNBOOK.md) | Sổ vận hành gợi ý: train, publish, online, lịch, vòng đời model |
| [`Recommendation_Implementation_Spec_Codex.md`](Recommendation_Implementation_Spec_Codex.md) | Đặc tả tiếng Việt 1.177 dòng (nguồn yêu cầu của phần gợi ý); đã đánh dấu là tài liệu lịch sử |
| [`checkpoint.pptx`](checkpoint.pptx) | Slide checkpoint cũ (13 slide: Oracle, outbox, Bronze/Silver/Gold, demo mẫu); không nói về hệ gợi ý; giữ nguyên |

# CHƯƠNG 11. File có trên máy nhưng không nằm trong Git

| Đường dẫn | Là gì |
|---|---|
| [`.github/modernize/java-upgrade/.gitignore`](.github/modernize/java-upgrade/.gitignore) | Của công cụ nâng cấp Java (bị ignore) |
| [`.github/modernize/java-upgrade/hooks/scripts/recordToolUse.sh`](.github/modernize/java-upgrade/hooks/scripts/recordToolUse.sh) | Hook ghi lại việc dùng tool của công cụ đó (bản shell; chỉ ghi lệnh terminal vào file JSONL cạnh nó, không gọi mạng; cả `.github/` bị ignore) |
| [`.github/modernize/java-upgrade/hooks/scripts/recordToolUse.ps1`](.github/modernize/java-upgrade/hooks/scripts/recordToolUse.ps1) | Bản PowerShell của hook trên |
| [`flink-recommendation/target/`](flink-recommendation/target/) | Kết quả build Maven (jar, class, báo cáo test); sinh lại bằng `mvn package` |
| [`recommendation/__pycache__/`](recommendation/__pycache__/) | Cache bytecode Python |
