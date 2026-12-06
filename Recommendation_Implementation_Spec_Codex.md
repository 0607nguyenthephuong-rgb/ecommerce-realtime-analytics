# Đặc tả triển khai Streaming Recommendation cho Codex

**Phiên bản:** 1.0 — 2026-11-29
**Dự án:** Ecommerce Realtime Analytics
**Repository:** <https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics>
**Nhánh đã đối chiếu:** `feature/flink-fast-path`
**Commit đã đọc:** `4c980cf2df3b9386140e9b62c592fa7faa4e4be8`
**Ngôn ngữ:** giải thích bằng tiếng Việt; tên module, schema, API và config bằng tiếng Anh.

> **Tài liệu lịch sử (2026-11-29).** Đây là đặc tả ban đầu; code hiện tại đã khác ở một số điểm. Ví dụ: job Flink không còn ghi `ecommerce.reco.closed_sessions` và `ecommerce.reco.late_events` (không có consumer), sự kiện muộn/không hợp lệ chỉ được ghi log. Trạng thái thực tế xem `docs/RECOMMENDATION_IMPLEMENTATION.md` và `PROJECT_MAP.md`.

> Đây là tài liệu giao việc triển khai, không phải báo cáo benchmark. Các ngưỡng ML và ngân sách tài nguyên bên dưới là mặc định khởi đầu cần kiểm chứng. Không tuyên bố hệ thống đã đạt chất lượng hoặc chạy đồng thời toàn bộ stack trên 11 GB RAM.

## 1. Mục tiêu và phạm vi bắt buộc

Xây recommendation system trên pipeline hiện có, với hai tốc độ cập nhật:

- Session features và trending cập nhật liên tục từ Kafka.
- Product reference, long-term user profile, item neighbors và model cập nhật định kỳ từ dữ liệu đã chuẩn hóa.

Giữ đủ các khả năng sau:

1. Dynamic user eligibility: chỉ materialize profile dài hạn cho user có đủ lịch sử.
2. Session-normalized category và brand preferences.
3. Exponential time decay, profile evidence và confidence.
4. Category-level price preference, tách purchase evidence và browsing evidence.
5. Repeat-purchase profile, recency và purchase interval.
6. Streaming session features và current-cart state.
7. Co-visitation candidates, category/brand candidates, repeat candidates và trending fallback.
8. LightGBM LambdaRank với implicit labels từ purchase tương lai.
9. Historical replay không dùng thông tin tương lai, cùng core retrieval/feature code với serving.
10. Incremental processing, correction, expiry và retry không đếm trùng.
11. FastAPI serving, model versioning, kiểm chứng correctness và benchmark tài nguyên.

Không thay thiết kế bằng một bản Lite cắt bỏ feature groups. Có thể chia milestone để triển khai, nhưng toàn bộ phạm vi trên phải có trong kết quả cuối.

Không cần thêm Redis, Feast, Airflow, Kubernetes, vector database hoặc neural recommender. Dùng Kafka, Spark/Delta, Flink và PostgreSQL đang có; thêm một Python API và scheduler nhẹ. Nếu sau benchmark cần thay đổi hạ tầng, ghi số liệu và lý do trước.

## 2. Hiện trạng repository và yêu cầu tích hợp

Các điểm dưới đây đã được đọc từ source tại commit nêu trên. Khi bắt đầu thực hiện, Codex phải đọc lại `AGENTS.md` nếu có, git status và source hiện tại; điều chỉnh đường dẫn nếu repository đã thay đổi.

| Thành phần hiện có | Đường dẫn / hành vi | Yêu cầu khi mở rộng |
| --- | --- | --- |
| CSV replay | `producer/producer.py` | Giữ stable `event_id` theo source file và line; không bắt replay lại toàn bộ dữ liệu để phát triển ML. |
| Oracle + outbox | `ingestion/oracle_payments.py`, `producer/oracle_producer.py` | Giữ luồng giao dịch và semantics payment hiện có. Outbox có thể phát lại cùng event. |
| Analytics topic | `ecommerce.events.replay` | Nguồn hành vi cho recommendation. Key hiện tại là `user_id`. |
| Payment topic | `ecommerce.payments` | Chứa payment failure; không coi là purchase label. |
| Bronze | `streaming/bronze_ingestion.py` | Mặc định Parquet; không bắt buộc đổi sang Delta. |
| Silver | `streaming/silver_ingestion.py` | Delta tại `silver/ecommerce_events_delta`, partition `event_month`, CDF enabled. |
| Silver dedup | `MERGE` theo `event_id`, chỉ insert khi chưa tồn tại | Không tự coi việc gửi lại cùng ID là một correction đã được áp dụng. |
| Gold hiện có | `streaming/gold_ingestion.py` | `gold/daily_product_metrics`; hiện chỉ đọc CDF `insert`. Không coi đây là correction-aware đầy đủ. |
| Flink payment | `deploy/flink/sql/rt_payment_metrics.sql`, `fraud_cep.sql` | Đang dùng Kafka timestamp để dashboard theo wall clock. Giữ hành vi này. |
| Serving DB | PostgreSQL 17; `deploy/postgres/init/01_rt_tables.sql` | Thêm migration riêng cho recommendation. Không đổi schema payment để dùng chung sai mục đích. |
| Runtime | Spark 3.5.8, Delta 3.3.2, Flink 1.20.3, Java 17 theo source | Kiểm tra compatibility theo version đã pin; không nâng major version chỉ vì docs stable mới hơn. |
| Chạy local | `scripts/mode.sh`, `scripts/run_pipeline.sh` | Hiện có ba Spark applications; chưa phải một driver dùng chung. Thêm mode/module mới có kiểm soát. |
| RAM | README mô tả WSL 11 GB và shift modes | Đây là số liệu repository tự báo cáo cho stack cũ; không phải benchmark recommendation. |

### 2.1. Khác biệt thời gian cần xử lý

Recommendation phải dùng **payload `event_time`** cho session gap, decay, rolling windows, labels và lịch cập nhật theo dữ liệu. Dataset đang có timestamp năm 2019; không được lấy `now()` năm 2026 để tính recency của replay.

Kafka timestamp, `bronze_ingested_at`, `silver_processed_at` và thời gian publish chỉ dùng cho availability/latency/operations. Không thay clock của payment dashboard hiện có.

### 2.2. Giá và purchase semantics

Source hiện tại thay `price` của purchase thành checkout amount từ Oracle catalogue; quantity không có trong public dataset thì mặc định 1. Silver hiện chưa giữ đầy đủ `quantity` hoặc unit-price metadata.

Yêu cầu mở rộng tương thích ngược:

- Giữ nguyên `price` hiện có để tránh thay revenue semantics của pipeline cũ.
- Bổ sung các field optional `quantity`, `source_price`, `checkout_unit_price`, `payment_status`, `event_schema_version` vào payload/Silver khi nguồn có thông tin.
- `observed_unit_price` cho ML: purchase ưu tiên `checkout_unit_price`; nếu có quantity và amount semantics rõ ràng thì lấy `price / quantity`; legacy record chỉ suy ra `quantity=1` khi đúng contract của nguồn.
- View/cart dùng giá quan sát tại event. Không gán giá checkout lịch sử cho mọi view.
- Legacy missingness phải có flag; không âm thầm coi missing quantity bất kỳ là chắc chắn 1.
- Analytics purchase đang là purchase thành công sau mô phỏng payment. Manifest phải ghi `purchase_semantics=successful_analytics_purchase` và decline configuration nếu biết.
- Không trình bày kết quả trên simulated outcomes như conversion thực tế của cửa hàng.
- Sửa producer ảnh hưởng payload mới; với dữ liệu Bronze cũ có thể parse lại sang ML view riêng. Không reset Oracle/Kafka/Silver để bổ sung field.

## 3. Kiến trúc đích và ownership

```mermaid
flowchart TD
    K["Kafka analytics events"] --> L["Spark Bronze và Silver"]
    K --> F["Flink recommendation job"]
    L --> B["Một ML batch application"]
    B --> G["Gold ML và run manifests"]
    G --> P["PostgreSQL feature projection"]
    F --> O["Kafka session và trending snapshots"]
    O --> C["Python projection consumer"]
    C --> P
    G --> T["Historical replay và LightGBM"]
    T --> M["Model registry"]
    P --> A["FastAPI recommendation"]
    M --> A
```

Các ownership bắt buộc:

- Silver là nguồn canonical cho offline ML; chỉ writer Silver được ghi bảng đó.
- Flink ghi Kafka snapshots/dirty-session notifications; consumer projection ghi riêng bảng `reco_rt_*` trong PostgreSQL.
- ML batch là writer duy nhất cho `gold_ml/*`.
- Materializer ghi riêng bảng `reco_*` batch features; không ghi đè `reco_rt_*`.
- API không quét Silver và không aggregate lịch sử user khi request tới.
- Session summary canonical từ Silver được dùng chung cho eligibility, preference, purchase và co-visitation. Flink có các aggregate tương tự để phục vụ realtime; không tuyên bố hai engine không làm trùng bất kỳ phép tính nào.
- Flink close notification là tín hiệu ưu tiên xử lý, không phải bằng chứng rằng Silver đã ingest đủ dữ liệu.

Mỗi ML refresh dùng một SparkSession, thực hiện các stage tuần tự và giải phóng cache giữa stage. Không tạo một driver cho mỗi bảng Gold.

## 4. Quy ước thời gian, thứ tự và snapshot

### 4.1. Các trường thời gian

| Tên | Ý nghĩa |
| --- | --- |
| `event_time` | UTC business time từ payload. |
| `event_key` | `(event_time, event_id)` để có thứ tự xác định khi replay. |
| `observed_at` | Thời gian hệ thống thực sự nhận event; không suy ra từ event time. |
| `data_as_of` | Mốc event time của feature refresh. Chỉ dùng event có `event_time < data_as_of` cho batch features. |
| `published_at` | Wall-clock time feature bundle sẵn sàng phục vụ. |
| `mass_ref_ts` | Mốc tham chiếu của các decayed sufficient statistics. |
| `source_frontier` | Watermark/completeness frontier được nguồn cung cấp, không phải `max(event_time)` tùy tiện. |
| `label_observed_until` | Mốc dữ liệu đủ để kết luận label horizon đã hoàn tất. |

Đặt Spark timezone và PostgreSQL sessions về UTC. Timezone hiển thị có thể khác, nhưng feature day boundaries dùng UTC.

### 4.2. Daily window contract

Mặc định dùng **calendar-day windows** để daily buckets có thể cập nhật chính xác:

- Nếu `D = UTC_DATE(t)`, cửa sổ 60 ngày gồm `D-59 ... D`, chỉ lấy dữ liệu đã có trước cutoff.
- Active trong 30 ngày: có event ngày `D-29 ... D`.
- Product/co-visitation 7/14/30 ngày dùng quy ước tương tự.
- Đây không phải cửa sổ chính xác `60 × 24 giờ` lùi từ từng request. Nếu đổi sang rolling-hour semantics phải thêm partial-boundary handling và test mới.
- Session được gán vào session-day theo **timestamp event cuối**, không phải thời gian timer phát notification.
- Active days được đếm theo ngày thực sự có event; session đi qua nửa đêm có thể đóng góp hai active days.

### 4.3. Schedules và accelerated replay

- Session snapshot: tối đa mỗi 5 giây wall clock khi dirty; trending publish mỗi 30 giây wall clock.
- Profile/product refresh: mỗi 1 giờ event time, khi source frontier và Silver coverage cho phép.
- Neighbor/model refresh: mỗi 24 giờ event time.
- Scheduler có một lock toàn hệ thống cho các ML job nặng. Không tạo backlog một process cho mỗi giờ replay.
- Serving refresh có thể coalesce nhiều mốc quá hạn thành mốc mới nhất đủ dữ liệu, ghi các mốc bị coalesce.
- Historical evaluation phải replay đầy đủ lịch feature/index/model mà thí nghiệm tuyên bố; không lấy bundle cuối để lấp các mốc bị bỏ qua.
- Offline bounded replay có frontier từ phạm vi source đã đọc. Không dùng `MAX(event_time)` để chứng minh một partition khác đã đầy đủ.
- EOF có thể flush state kỹ thuật; không coi đó là thêm 24 giờ quan sát label. Query có horizon vượt dataset end là right-censored.

Trong streaming mode, lưu progress/offset fence theo Kafka partition: frontier được dùng cho ML phải đi kèm bằng chứng các source offsets tương ứng đã qua Bronze/Silver hoặc quarantine. Flink watermark tiến tới T trong khi Silver còn lag không đủ để publish canonical feature bundle tại T. Thu thập progress này từ ingestion checkpoints/metadata bằng module có ownership rõ; không suy ra chỉ từ một row Silver mới nhất. Bounded offline input có thể dùng completeness certificate của phạm vi đã đọc thay cho Kafka fence. Nếu chưa chứng minh được coverage, giữ bundle cũ và báo freshness/lag.

## 5. Configuration mặc định

Tạo `configs/recommendation.yaml`; tất cả giá trị dưới đây phải cấu hình được và lưu config hash trong manifest.

```yaml
schema_version: 1
clock:
  timezone: UTC
  mode: replay                      # replay | live
  daily_window_mode: calendar_days
session:
  gap_minutes: 30
  watermark_out_of_orderness_seconds: 120
  allowed_lateness_minutes: 5
  idle_partition_timeout_seconds: 60
  snapshot_interval_seconds: 5
  recent_items_limit: 20
  state_backend: rocksdb             # verify pinned Flink support
eligibility:
  history_days: 60
  recent_activity_days: 30
  min_completed_sessions: 3
  min_active_days: 3
  min_session_item_interactions: 20
profile:
  history_days: 60
  half_life_days: 14
  confidence_prior_sessions: 5.0
  price_prior_strength: 5.0
  price_min_purchase_items: 3
interaction_weights:
  view: 1.0
  cart: 3.0
  purchase: 6.0
  remove_from_cart: 0.0
product:
  windows_days: [1, 7, 30]
  catalog_active_lookback_days: 90
  refresh_event_minutes: 5
covisitation:
  history_days: 14
  half_life_days: 7
  context_items: 10
  neighbor_top_k: 50
  min_pair_sessions: 2
candidates:
  limit: 200
  covisitation_budget: 120
  category_budget: 40
  brand_budget: 20
  repeat_budget: 20
  trending_budget: 50
  reserved_per_nonempty_source: 10
  exclude_current_cart: false
  exclude_purchased_in_current_session: true
training:
  target: purchase_within_horizon
  label_horizon_hours: 24
  query_positive_event_positions: [1, 5]
  max_queries_per_session: 2
  history_days: 28
  validation_days: 3
  test_days: 3
  max_training_rows: 3000000
  max_candidates_per_query: 200
  selection_seed: 20261129
  early_stopping_rounds: 50
  n_estimators: 500
  learning_rate: 0.05
  num_leaves: 31
  max_bin: 127
  histogram_pool_size_mb: 256
  n_jobs: 4
resources:
  heavy_job_concurrency: 1
  spark_shuffle_partitions: 8
  training_process_budget_mb: 3072
  minimum_host_headroom_mb: 2048
  api_workers: 1
```

`max_training_rows=3M` chỉ là guardrail cho cấu hình local. Chọn nguyên query groups bằng deterministic sampling để tuân thủ giới hạn; không cắt một query thành hai phần. Báo cáo số query/positive bị loại vì budget và chất lượng theo quy mô train.

Không coi những ngưỡng này là đã được paper chứng minh tối ưu cho dataset. Dùng ablation/benchmark để điều chỉnh.

## 6. Data contracts và logical schemas

Mọi field ID giữ đúng kiểu: `user_id`, `product_id` là int64; `category_id` là string theo Silver hiện tại; `brand` normalized string. Không cast ID qua float, không dùng Python `hash()` làm stable ID.

Null category/brand phải có missing flag. Không gán mọi missing item vào một preference group khổng lồ. Có thể dùng `category_code` làm fallback nếu có và ghi `category_key_source`; không tự suy đoán category khi không có metadata.

### 6.1. Canonical event view

`ml_events` là view/projected DataFrame từ Silver, không bắt buộc copy cả Silver:

```text
event_id string, event_time timestamp, event_date date, event_month string
event_type enum(view, cart, remove_from_cart, purchase)
user_id int64, product_id int64, source_user_session string nullable
category_key string nullable, category_code string nullable, brand_key string nullable
observed_unit_price decimal nullable, quantity int nullable
price_source string, quantity_assumed bool, payment_status string nullable
kafka_partition int, kafka_offset int64, observed_at timestamp
source_snapshot_version int64
```

Chấp nhận zero price; `log1p(price)` vẫn xác định. Invalid/negative price đi theo validation/quarantine, không đổi thành 0 để hợp thức hóa.

### 6.2. Session và activity tables

| Logical table | Primary key | Các field chính |
| --- | --- | --- |
| `session_summary` | `session_key` | `user_id`, `anchor_event_id`, `start_time`, `last_event_time`, `close_after`, `is_final`, `is_deleted`, `summary_version`, `content_hash`, `source_snapshot_version`, `source_user_sessions`, event counts, distinct item counts, `active_dates`, `category_q`, `brand_q`, `price_stats`, `purchase_events`, `item_sequence_ref`. |
| `session_items` | `(session_key, product_id)` | `first_positive_time`, `first_positive_event_id`, `last_event_time`, `max_positive_weight`, category/brand observation, price observation, per-type counts, cart last-operation key, `summary_version`. |
| `user_daily_activity` | `(user_id, activity_date)` | `event_count`, `positive_event_count`, `last_event_time`, `completed_sessions_ending_today`, `session_item_interactions_ending_today`, `purchase_sessions_ending_today`, `run_id`. |
| `user_activity_index` | `user_id` | `completed_sessions_60d`, `active_days_60d`, `session_item_interactions_60d`, `last_event_time`, `eligible`, `eligibility_valid_until`, `next_expiry_date`, `data_as_of`. |

`session_items` là child table vật lý của session summary để tránh giữ một array khổng lồ trong một row. Đây không phải một tập feature bị cắt giảm. Không copy raw JSON events vào summary. Khi cần replay từng prefix, tham chiếu về Silver với input snapshot/version đã pin.

`purchase_events` có thể là child projection nếu nhiều record: `(event_id, user_id, product_id, event_time, session_key, unit_price)`. Không gom purchase thành chỉ một timestamp nếu muốn tính interval chính xác.

### 6.3. User profile tables

| Logical table | Primary key | Các field chính |
| --- | --- | --- |
| `user_preference_daily` | `(user_id, session_day)` | `day_ref_ts`, sparse category/brand mass maps, evidence mass, squared-weight mass, category price moments/counts, session counts. Chỉ materialize cho user đã eligible hoặc đang bootstrap. |
| `user_profiles` | `user_id` | `profile_version`, `eligible`, `eligibility_valid_until`, `mass_ref_ts`, evidence masses, count/recency summaries, last activity, repeat ratio, profile quality flags. |
| `user_category_profile` | `(user_id, category_key)` | category mass, normalized affinity, purchase/browse price means/variances/counts, `profile_version`. |
| `user_brand_profile` | `(user_id, brand_key)` | brand mass, affinity, support, `profile_version`. |
| `user_purchase_profile` | `(user_id, product_id)` | count in profile window, first/last purchase in window, repeat count, interval sum/count/mean, reliability, `profile_version`. |
| `profile_versions` | `(user_id, profile_version)` | Immutable profile header và tham chiếu immutable category/brand/purchase content, `data_as_of`, `published_at`, config/schema hash. |

Không chỉ lưu version header rồi tham chiếu các bảng current sẽ bị overwrite. Child content của historical version phải đọc lại được bằng key/version, hoặc đóng gói sparse payload vào version record.

### 6.4. Product, retrieval và ML tables

| Logical table | Primary key | Các field chính |
| --- | --- | --- |
| `product_reference_versions` | `(product_id, reference_version)` | category/brand/observed price, `first_seen_time`, `data_as_of`, availability interval, metadata source. |
| `product_daily_metrics` | `(product_id, event_date)` | views, carts, removals, purchases, exact distinct users/sessions nếu được tính; correction-aware. |
| `product_features` | `product_id` | rolling counts 1/7/30d, smoothed action ratios, recent price, support, feature version. |
| `item_pair_daily_counts` | `(session_day, source_item, target_item)` | decayed-reference pair mass, distinct contributing sessions, `day_ref_ts`; diagonal rows là node-support mass. |
| `item_covisitation` | `(index_version, source_item, target_item)` | score, rank, support, `data_as_of`, `published_at`. |
| `recommendation_queries` | `query_id` | user/session, cutoff key, origin `replay/online`, profile/reference/index/product versions, schema/config/policy versions, horizon, censoring status. |
| `candidate_features` | `(query_id, product_id)` | compact matching/session/product features, source flags, retrieval score, sampled status. |
| `training_labels` | `(query_id, product_id, label_version)` | `label`, `horizon_end`, `observed_until`, provenance snapshot, correction version. |
| `model_evaluation` | `(model_version, dataset_version, cohort, metric)` | value, numerator/denominator, candidate policy, time range. |
| `pipeline_runs` | `run_id` | input versions/ranges, cutoff, config hash, state, output Delta versions, counts, errors, published bundle ID. |
| `model_registry` | `model_version` | artifact path, checksum, feature order/schema hash, training data range, label maturity, metrics, status. |

Những bảng nhỏ có thể cùng một control store hoặc một physical table theo namespace. Không biến từng logical table thành một service/process.

## 7. Sessionization và streaming features

### 7.1. Định nghĩa session thống nhất

- Canonical session là chuỗi event của cùng `user_id`, liên tiếp theo event time, khoảng cách giữa hai event liền nhau **không vượt 30 phút**.
- Gap đúng 30 phút vẫn cùng session; gap lớn hơn 30 phút tạo session mới. Test boundary này ở cả Spark và Flink.
- `source_user_session` chỉ giữ để audit/đối chiếu; không dùng thẳng làm canonical key vì dataset có thể thiếu/reuse session ID.
- `anchor_event_id` là ID event đầu tiên theo `event_key`.
- `session_key = sha256(schema_version || user_id || anchor_event_id)` với serialization có delimiter/length rõ ràng.
- `close_after = last_event_time + gap`; final khi watermark vượt `close_after + allowed_lateness` theo boundary được implementation chốt và test.
- Long-term profiles chỉ nhận final sessions. Current session vẫn phục vụ online features.

Khi event đến muộn làm đổi anchor hoặc gộp hai sessions: tombstone old keys, tạo canonical key mới và đưa toàn bộ old/new affected entities vào correction set. Không giả định stable key không bao giờ đổi.

### 7.2. Flink implementation

Thêm Java DataStream module tương thích Flink 1.20.3/Java 17, vì nested session maps, per-item state, snapshot versions và late-session merging vượt quá các SQL payment job hiện có. Không nâng version Flink hoặc viết pseudo API chưa compile được.

Job gồm analytics source, validation/dedup, keyed user session processing, trending aggregation và Kafka output. Khi khả thi gộp vào một job để tiết kiệm cluster slots; không đổi checkpoint của payment job.

State theo user/session:

- Active/revisable session intervals, event-time timers và per-item statistics.
- Seen event IDs của những session còn nằm trong retention để tránh outbox duplicate.
- Event counts, active date counters, sparse category/brand maps.
- Current-cart last operation per item: `cart` -> present; `remove_from_cart`/`purchase` -> absent, so theo `event_key`, không theo arrival order.
- Recent 20 positive items cho retrieval, nhưng per-item statistics của toàn session vẫn được giữ.
- Processing-time timer phát dirty snapshot mỗi 5 giây; event-time timer close/finalize theo dữ liệu.

Event muộn còn trong retention phải cập nhật đúng session cũ hoặc merge intervals. Có thể buffer/reorder events bằng event-time timers; không giả định Flink window tự trả event đã sắp xếp.

Event quá muộn sau khi state đã xóa đi vào `ecommerce.reco.late_events`, đồng thời vẫn được Silver/correction pipeline xử lý. Không đưa nó vào một session realtime mới tại wall clock hiện tại.

Dùng RocksDB keyed state để state lớn có thể spill; recent deque có bound nhưng item maps và dedup sets vẫn tăng theo session. Đo long-session outliers, state bytes, disk và checkpoint duration. Không tự truncate session hoặc bỏ event để giữ RAM; nếu cần giới hạn vận hành phải báo số liệu, quarantine rõ và không gọi kết quả là exact.

Một session hết hạn theo event time có thể còn row trong Postgres khi stream idle. Snapshot phải có `last_event_time`, `session_key`, version và trạng thái; API kiểm tra data clock/gap trước khi dùng như active session. Processing-time cleanup chỉ dọn tài nguyên, không phát minh business events.

### 7.3. Kafka outputs và projection consumer

Các topic mới, retention/config phải khai báo trong script setup:

| Topic | Key | Payload |
| --- | --- | --- |
| `ecommerce.reco.session_snapshots` | `user_id` | Active session snapshot hoặc tombstone, revision, epoch, input offsets, event-time coverage. |
| `ecommerce.reco.closed_sessions` | `session_key` | Close/final/replace notification và affected old keys. |
| `ecommerce.reco.trending_snapshots` | `scope_key` | Top items global/category, counts/scores, data window. |
| `ecommerce.reco.late_events` | `user_id` | Event + reason + source offsets để reconcile. |

Projection consumer Python dùng batched Postgres upsert; commit Kafka offsets sau DB commit. Retry cùng message phải đặt lại cùng snapshot, không cộng counter.

Snapshot ordering phải chống restore/retry: dùng epoch và revision được checkpoint, cùng durable source offsets; upsert chỉ chấp nhận revision mới. Nếu mất toàn bộ state/checkpoint, tạo epoch mới qua controlled bootstrap, không chấp nhận stale writer từ epoch cũ.

Một user có thể còn nhiều revisable session intervals, nhưng `reco_rt_session` chỉ biểu diễn interval mới nhất làm current context. Sửa một old session không được overwrite current session mới hơn. Tombstone chỉ được clear projection nếu session key/epoch khớp row đang active; old-key replacements cũng phải qua cùng check.

Nếu dùng Kafka sink exactly-once, phải cấu hình transaction timeout/IDs đúng và consumer `read_committed`; nếu chọn at-least-once vẫn phải đạt idempotent projection. Ghi delivery guarantee thực tế, không gọi toàn pipeline là exactly-once chỉ vì Flink checkpoint bật.

Trending dùng recent event-time buckets, trọng số view/cart/purchase như config, loại duplicate IDs. Publish top global/category từ dữ liệu trước frontier; không quét Gold ở mỗi API call.

## 8. Canonical session summary và reconciliation

ML batch đọc Silver CDF để xác định changed events/users và old/new date/product keys; snapshot Silver đọc bằng `versionAsOf` đã pin cho run.

Normal append path chỉ xử lý session mới hoặc session còn mở bị thay đổi. Correction path đọc lại canonical events của affected session range, mở rộng range đến khi gặp session boundaries chắc chắn ở cả hai phía.

Không chỉ đọc `event_time ± 30 phút` cố định: một session có thể kéo dài nhiều giờ; bridging event có thể kéo theo cả hai session dài. Cần lấy old interval bounds và mở rộng tiếp nếu chưa thấy gap đóng.

Mỗi session summary có:

- Absolute event/per-item totals, active dates, q vectors và price moments.
- Content hash theo sorted canonical serialization; hash không chứa `updated_at`.
- `summary_version` thay đổi khi content thay đổi; retry content giống nhau không tạo version mới.
- `is_final` dựa trên coverage và session timer, không chỉ vì batch kết thúc.
- Old-key tombstones khi split/merge/delete làm biến mất session.

`session_items` tạo từ cùng một aggregation stage, được cache có giới hạn để dùng cho q, price, co-visitation và purchase projection, sau đó unpersist.

Lưu `next_finalize_at`/pending-session index để refresh phát hiện session vừa đủ finality dù CDF batch không có event mới. Affected set gồm changed events, sessions đến hạn finalization, users/products/pairs đến hạn expiry và correction queue. Không return sớm chỉ vì CDF rỗng; session closure và window expiry vẫn là thay đổi hợp lệ.

Khi dùng batch sessions API hoặc custom Spark grouping, kiểm tra API/version cụ thể và kết quả boundary với reference Python implementation. Không gom toàn bộ lịch sử của mọi user về driver.

## 9. Eligibility và vòng đời profile

### 9.1. Activity index

`user_daily_activity` có hai loại contribution trong một daily record:

- Event activity thực tế theo `event_date`: event counts và last event.
- Final-session metrics theo ngày event cuối: completed sessions, distinct positive session-item interactions, purchase sessions.

`session-item interaction` nghĩa là một cặp `(session_key, product_id)` có ít nhất một view/cart/purchase, đếm một lần dù view lặp lại 100 lần. `remove_from_cart` riêng lẻ không tạo positive interaction.

Eligibility tại cutoff:

```text
completed_sessions_60d >= 3
AND active_days_60d >= 3
AND session_item_interactions_60d >= 20
AND has_activity_in_last_30_calendar_days
```

Daily activity bucket bị sửa phải được thay thế bằng absolute values. User index chỉ cập nhật cho user có bucket mới/sửa hoặc bucket vừa hết hạn; expiry phải chạy cả khi user không có event mới.

Tính `eligibility_valid_until` là mốc đầu tiên mà expiry có thể làm eligibility thay đổi nếu không có dữ liệu mới. API không dùng profile quá mốc này; fallback tới session/trending cho tới khi batch tái xác nhận.

### 9.2. Lifecycle

| Transition | Hành động |
| --- | --- |
| Chưa eligible -> chưa eligible | Giữ activity index nhẹ; không tạo long-term category/brand/purchase profile. |
| Chưa eligible -> eligible | Bootstrap từ **toàn bộ final sessions còn trong 60-day window**, không chỉ session vừa tới. Tạo daily preference buckets và profile đầu tiên. |
| Eligible -> eligible | Rebuild touched daily preference buckets; aggregate tối đa 60 daily rows/maps cho affected user. |
| Eligible -> không eligible | Ngừng serving profile, ghi reason; giữ canonical summaries để có thể bootstrap lại. Không dùng stale profile để vượt gate. |
| Eligible lại | Bootstrap từ history hiện còn hiệu lực, không hồi sinh profile cũ thiếu expiry/correction. |

Profile offline inactive có thể dọn sau retention cấu hình; version đã được training query tham chiếu phải còn tồn tại hoặc đã được materialize đủ. Không xóa historical feature versions chỉ vì user mất eligibility.

## 10. Session-normalized, time-decayed preferences

### 10.1. Per-session contribution

Với mỗi positive item `i` trong final session `s`:

```text
a[s,i] = max(weight(event_type)) trên các positive events của item đó trong session
```

Repeated views không tăng preference vô hạn. Removal không tạo âm mass; nó được giữ ở cart/removal features. Purchase rồi removal không xóa purchase evidence.

Category của item dùng observation mới nhất hợp lệ trong session theo event key; metadata changes phải qua version/correction contract. Với known categories:

```text
A[s,c] = sum(a[s,i] for items assigned to category c)
q[s,c] = A[s,c] / sum(A[s,j] for known categories j)
```

Tương tự cho brand. Nếu không có known category/brand, vector tương ứng rỗng; không chia cho 0. Lưu riêng `category_known_fraction` và `brand_known_fraction`.

Đặt `t_s = last_event_time`, `lambda = ln(2) / half_life_seconds`:

```text
M[u,c,t] = sum(exp(-lambda * (t-t_s)) * q[s,c])
P[u,c,t] = M[u,c,t] / sum_j M[u,j,t]
```

Chỉ sum các final sessions của user trong profile calendar window. Category và brand có denominator riêng, chỉ gồm sessions có vector tương ứng.

### 10.2. Daily sufficient statistics chính xác

Với bucket ngày `d`, lấy `r_d = UTC midnight đầu ngày`. Lưu:

```text
category_mass[d,c] = sum(exp(lambda*(t_s-r_d)) * q[s,c])
brand_mass[d,b]    = sum(exp(lambda*(t_s-r_d)) * q_brand[s,b])
evidence_mass[d]   = sum(exp(lambda*(t_s-r_d)))
evidence_sq[d]     = sum(exp(2*lambda*(t_s-r_d)))
```

Tại thời điểm `t`, nhân daily mass với `exp(-lambda*(t-r_d))`; squared mass với bình phương hệ số đó. Đây là factorization exact cho exponential decay, không phải xấp xỉ gán mọi session vào midnight.

Rebuild bucket từ canonical summaries khi thêm/sửa/xóa session; MERGE bằng absolute result. Nếu bucket rỗng, xóa/zero nó theo contract, không để stale row.

Aggregate daily buckets cho user eligible thay vì quét raw events. Hard-window expiry bỏ cả ngày theo calendar contract. Nếu dùng session-level subtraction, phải trừ contribution đã decay tới cùng reference time.

### 10.3. Confidence và shrinkage

```text
E_u(t) = sum_s exp(-lambda*(t-t_s))
confidence_u(t) = E_u(t) / (E_u(t) + confidence_prior_sessions)
```

Đây là evidence-based heuristic, không phải xác suất calibrated. Khi user không hoạt động, E/confidence giảm; normalized affinity giữ nguyên nếu mọi dimension decay cùng tốc độ.

Có thể ghi thêm `ESS = E^2 / sum(w_s^2)` như diagnostic. Không dùng ESS đơn độc để đại diện recency vì common decay không làm ESS giảm.

Feature matching dùng cả `raw_affinity`, `confidence` và affinity được shrink:

```text
shrunk_affinity = confidence * user_affinity
                 + (1-confidence) * population_affinity_at_cutoff
```

Population priors phải có cùng time/availability contract. User không eligible dùng prior, missing-profile flag và session features.

## 11. Category-level price và repeat-purchase features

### 11.1. Price preference

Giữ hai channel theo category:

- Purchase-price channel: observed unit price của purchase thành công, mỗi distinct purchased item trong một session đóng góp một observation; một event duplicate không tăng count.
- Browse-price channel: mỗi distinct positive item trong session dùng một observation giá hợp lệ cuối cùng. Chuẩn hóa tổng trọng số channel trong mỗi session về 1 để phiên dài không áp đảo.

Lưu decayed moments của `x=log1p(price)`: `sum_w`, `sum_wx`, `sum_wx2`; lưu raw support count riêng cho gating. Có thể lưu arithmetic mean price bằng sum/count bổ sung, nhưng matching mặc định dùng log scale.

```text
mu = sum_wx / sum_w
variance = max(sum_wx2 / sum_w - mu*mu, 0)
```

Mu/sigma purchase và browse đều là feature. Preferred channel ưu tiên purchase khi raw support >= 3; còn lại browse; nếu đều thiếu dùng category population prior tại cutoff. Shrink mean theo evidence với `alpha = evidence/(evidence+price_prior_strength)`.

Candidate matching gồm signed log-price difference, absolute distance chuẩn hóa bằng `max(sigma, sigma_floor)`, channel/support/missing flags. Không coi giá đã xem là ngân sách chắc chắn của user.

### 11.2. Repeat purchase contract

Mặc định định nghĩa repeat **trong profile window**, không gọi là lifetime repeat:

```text
n[u,i] = số distinct purchase event IDs của item i trong final sessions thuộc window
repeat_count[u,i] = max(n[u,i]-1, 0)
repeat_ratio[u] = sum_i repeat_count[u,i] / max(sum_i n[u,i], 1)
```

Lấy purchase timestamps theo event key, tính intervals giữa các purchases liền nhau. Lưu interval sum/count/mean, first/last purchase và support. Hai events khác ID cùng timestamp có interval 0 hợp lệ, cần flag nếu chiếm tỷ lệ bất thường; không suy diễn quantity hoặc order ID mà source không có.

Khi correction hoặc window expiry thay đổi purchase history, recompute affected `(user,item)` từ purchase projection trong window. Không chỉ giữ `MAX(timestamp)` rồi giả định xóa max vẫn xử lý được.

Repeat candidates gồm items đã mua trong profile window, ưu tiên đủ interval support. Với một lần mua, vẫn có recency/history feature nhưng `mean_interval` missing. Không tự chế interval từ population mà không gắn nguồn.

Gating repeat item không dựa vào future purchase. Không loại toàn bộ purchased history khỏi candidates; chỉ loại purchased trong current session theo config mặc định.

## 12. Product reference, product features và co-visitation

### 12.1. Product reference

Không có product catalogue/stock feed đầy đủ trong public dataset. Tạo observed catalogue từ events đã biết tại cutoff; trạng thái `observed_active` chỉ có nghĩa là đã thấy gần đây, không có nghĩa chắc chắn còn hàng.

- Product lần đầu xuất hiện sau query cutoff không được có trong query candidates.
- Metadata và giá dùng observation mới nhất đã available trước cutoff; lưu source và missingness.
- Nếu dùng Oracle catalogue cho serving, phải có CDC/version/first-seen contract. Không dump catalogue cuối dataset để phục vụ historical queries.
- Refresh mỗi 5 phút event time hoặc khi có changed products; publish riêng phiên bản reference.
- Product không xuất hiện trong 90 ngày mặc định không active; có thể cấu hình khác sau khi đo coverage.

### 12.2. Product features

Tái sử dụng bảng daily product metrics hiện có nếu schema và correction contract đáp ứng. Có thể tạo `gold_ml/product_daily_metrics` riêng để không làm hỏng Gold analytics; khi đó ghi rõ khác biệt và tránh hai writer cùng bảng.

Feature chính: view/cart/removal/purchase counts 1/7/30 ngày, smoothed cart/view và purchase/view ratios, purchase/cart ratio, recent observed unit price, recency, support và category/brand metadata.

Daily distinct user counts không được cộng để gọi là distinct users 7/30 ngày. Nếu cần feature distinct theo rolling window, tính đúng từ user-product contributions hoặc đặt tên approximate và đo sai số. Mặc định chỉ bắt buộc daily distinct, không cần invent thêm rolling distinct feature.

Smoothing dùng prior từ lịch sử trước cutoff:

```text
purchase_view_ratio = (purchase_count + alpha * prior_rate) / (view_count + alpha)
```

Đây là action ratio của log, không phải calibrated CTR/CVR vì dataset không có impression log đầy đủ và denominator chưa chắc là trials độc lập.

Expiry chạy cho product có bucket rời khỏi window kể cả khi không có event mới.

### 12.3. Co-visitation contribution

Với final session, tạo chuỗi distinct positive items theo **lần xuất hiện positive đầu tiên**; mỗi item có max interaction weight `a[s,i]`. Một product chỉ xuất hiện một lần trong chuỗi này.

Cho `L_s` là số unique positive items. Với hai vị trí `p < q`, `q-p <= context_items`:

```text
pair_contribution[s,i,j] = min(a[s,i], a[s,j]) / max(L_s, 1)
node_contribution[s,i]   = a[s,i] / max(L_s, 1)
```

Emit hai chiều `(i,j)` và `(j,i)` với cùng contribution; không emit self-edge để retrieval. Lưu node contribution dưới diagonal `(i,i)` trong bảng statistics nhưng loại diagonal khỏi neighbor results.

Mỗi `(session,i,j)` đóng góp support 1. Decay theo last event time của session, với half-life 7 ngày và calendar window 14 ngày. Daily reference factorization giống profile nhưng dùng lambda của co-visitation.

Tổng hợp:

```text
C[i,j,t] = decayed pair mass
N[i,t]   = decayed node mass
score[i,j,t] = C[i,j,t] / sqrt(max(N[i,t],eps) * max(N[j,t],eps))
```

Lọc `pair_session_support >= min_pair_sessions` **khi materialize index**; không xóa low-support statistics khỏi offline store vì chúng có thể tăng sau này. Top 50 neighbors/item, tie-break bằng product ID để tái lập.

### 12.4. Incremental pair updates không ghi toàn bộ raw pairs

Không lưu một bảng vĩnh viễn chứa mọi session-pair contribution nếu không có benchmark chứng minh cần thiết.

Default exact update protocol:

1. Trước khi sửa summary, pin version của old summaries và old pair-daily table trong run manifest.
2. Với changed sessions, tạo old contributions và new contributions từ old/new `session_items`; coalesce cùng `(day,src,dst)` ngay trong partition, rồi aggregate.
3. Tính signed delta `new - old`, gồm cả support và diagonal node mass.
4. Đọc **base pair table version đã pin**, lấy old absolute values cho affected keys; tính `absolute_new = absolute_base + signed_delta`.
5. MERGE bằng SET absolute values, không `target.count += delta` khi retry.
6. Retry đọc lại cùng base versions/deltas. Xóa row khi mass/support về 0; tiny negative do floating point chỉ clamp trong tolerance, negative lớn phải fail DQ.

Bootstrap có base bằng 0; pair generation chạy distributed, local aggregation sớm. Không collect hàng trăm triệu pairs về Python/driver. Log emitted pairs, aggregated keys, shuffle bytes, spill và peak memory.

Đổi context window 10 -> 20/full-session làm thay đổi định nghĩa thuật toán. Tạo index version/config mới và chạy quality comparison; không tuyên bố exact-equivalence với full-session co-visitation.

## 13. Candidate generation và ranking features

### 13.1. Một candidate generator dùng chung

Implement Python core có interface tương đương:

```python
generate_candidates(context, stores, policy) -> list[Candidate]
build_features(context, candidates, stores, schema) -> FeatureBatch
```

`stores` có hai adapter: historical replay state và PostgreSQL serving snapshot. Retrieval semantics, tie-break, filters, fallback và feature formulas phải dùng cùng core; không viết hai bộ rule riêng.

Sources:

| Source | Cách lấy | Score / budget |
| --- | --- | --- |
| Co-visitation | Neighbors của tối đa 20 recent session items | Sum neighbor scores với recent-seed decay; budget 120. |
| Category | Items có rolling popularity cao trong categories có affinity cao | Session affinity + confidence-weighted user affinity; budget 40. |
| Brand | Tương tự theo brand | Budget 20. |
| Repeat | Previously purchased items của eligible user | Recency/interval/support heuristic; budget 20. |
| Trending | Global/category recent trending | Budget 50; cũng là fallback. |

Đây là source budgets trước dedup. Hợp nhất theo product ID, giữ mọi source flags/scores. Mỗi nonempty source được reserve tối đa 10 slots trước khi fill tới 200 bằng fusion score. Nếu tổng reservations vượt limit, giảm theo deterministic round-robin đã test.

Chuẩn hóa thứ hạng từng source bằng reciprocal rank `1/(60+rank)` rồi cộng với source weights cấu hình; không so trực tiếp raw price-affinity score với raw pair count. Repeat heuristic chỉ tác động retrieval; ranker nhận đủ raw features.

Filters tại cutoff:

- Product đã biết và observed-active; metadata thiếu vẫn có thể vào trending nhưng có flags.
- Loại item đã purchase trong current session theo mặc định.
- Cart items được giữ theo mặc định; ranker nhận cart flag. Nếu bật exclude-cart, target eligibility trong evaluation cũng phải áp dụng đúng rule tại cutoff.
- Không loại toàn bộ historical purchased products, vì cần repeat recommendation.
- Không loại items chỉ vì user chưa từng xem category/brand đó.
- Nếu thiếu candidates, mở rộng trending rồi known-active catalogue theo deterministic popularity/tie-break; trả ít hơn limit nếu catalogue nhỏ, không bịa items.

User mới/không eligible vẫn có recommendation bằng session + co-visitation + trending. Không bỏ user này khỏi evaluation.

### 13.2. Feature registry

Tạo một registry khai báo tên, dtype, missing policy, formula version và thứ tự cố định. Export schema hash cùng model. Không dùng raw user/product IDs làm numeric model features.

| Group | Các feature bắt buộc |
| --- | --- |
| Session | positive event count; view/cart/purchase/removal counts; unique items/categories/brands; duration; time since last interaction; current-cart count; recent item/category/brand context. |
| User | eligibility flag; completed sessions, active days, session-item interactions; last-activity recency; evidence/confidence; purchase count; repeat ratio; profile age/staleness; missingness. |
| Product | counts 1/7/30d; smoothed action ratios; recent price; observation recency; metadata/support flags. |
| Category matching | session category affinity; user raw/shrunk affinity; population prior; known/missing flag. |
| Brand matching | session brand affinity; user raw/shrunk affinity; support/missing flag. |
| Price matching | log price; purchase/browse category means; signed/absolute standardized price distances; support; selected channel/missing flag. |
| Repeat matching | previously-purchased flag; count; days since last purchase; mean interval; interval support; recency/interval ratio khi có mẫu số hợp lệ. |
| Retrieval | source flags; source ranks; fused retrieval score; co-visitation aggregated/max score; number of supporting recent seeds. |
| Operational quality | session snapshot stale/missing; profile expired/missing; fallback flags. Không dùng processing latency như target proxy. |

Missing numeric features dùng NaN nếu LightGBM hỗ trợ và thêm flag khi cần phân biệt absence với zero. Affinity của category chưa thấy là 0 khi profile hợp lệ; cả profile missing phải có flag riêng. Price mean/interval không đủ support là missing, không phải 0.

Session categorical context/sequence là input để tính numeric matching; không nhét list/string trực tiếp vào LightGBM. Nếu muốn categorical IDs phải khai báo categorical encoding riêng và chứng minh no-leakage; bản mặc định không cần.

Serving load user sparse profile một lần, batch-fetch metadata/features/neighbors cho cả candidate set. Không thực hiện một SQL query cho từng candidate, không truy vấn Delta ở request path.

## 14. Historical replay, query capture và labels

### 14.1. Bài toán mặc định

Predict những sản phẩm user sẽ purchase thành công trong **24 giờ event time tiếp theo**, trong tập sản phẩm hợp lệ tại cutoff. Label binary:

```text
y(query,item) = 1 nếu có purchase của user cho item với t < purchase_time <= t+24h
               0 nếu horizon đã quan sát đầy đủ và không có purchase như vậy
```

Không gán label từ `cart` hoặc `view` trong cấu hình mặc định. Graded relevance là một experiment/config version khác, không âm thầm thay đổi target.

Các purchases cùng timestamp với cutoff không được coi là future positive mặc định; event ID chỉ là deterministic tie-break, không phải bằng chứng causal ordering.

User không mua trong horizon vẫn là query hợp lệ để đo coverage/no-positive frequency. LambdaRank training chỉ dùng groups có ít nhất một positive và một negative trong generated candidates; ghi số all-zero/all-one groups bị loại. Không coi những groups này là những query chưa từng xảy ra trong báo cáo hệ thống.

### 14.2. Query policy không nhìn tương lai

- Phát query sau positive event thứ 1 và thứ 5 của canonical session; tối đa 2 queries/session theo config.
- Không phát query ngay sau purchase; vị trí bị purchase chiếm thì bỏ query đó, không tìm một vị trí khác dựa trên future success.
- Policy chạy khi event đến, không chọn session/query vì biết sau đó có purchase.
- `query_id = sha256(policy_version || user_id || trigger_event_id)`; retry không sinh query mới.
- Service production có thể nhận nhiều request hơn. Training/query logging được sample theo policy công khai để kiểm soát số hàng; evaluation dùng cùng policy hoặc báo riêng policy khác.

### 14.3. Replay algorithm

```text
load fixed Silver input snapshot and config
iterate events in stable event-time order with bounded batches
before each event:
    advance simulated timers/frontier and publish scheduled bundles already available
apply current event to active session and observed catalogue state
if query policy triggers:
    resolve currently available profile/product/reference/neighbor versions
    generate candidates using shared core
    compute and capture feature values/immutable references now
    create pending label query
as future events arrive:
    update pending purchase-label matches
when horizon is fully observed:
    finalize labels and censoring status
```

Offline replay chạy theo logical event-time availability. Lưu riêng `simulated_available_from` và wall-clock `published_at` khi chạy experiment; không so timestamp 2019 với thời gian thực 2026. Nếu giả định batch compute latency bằng 0 tại scheduled boundary, ghi giả định đó trong manifest; không đưa bundles có source coverage vượt boundary vào quá khứ. Có thể cấu hình simulated publish lag để stress-test.

Feature batch tại boundary T chỉ dùng events `< T`; current-session features dùng prefix đã xử lý tới trigger key. Không join completed full-session summary để lấy session counts/categories tại một prefix sớm.

Reference/current product price từ request context có thể biết event vừa tới, nhưng rolling global statistics/index chỉ được lấy phiên bản đã publish trước query. Phải dùng cùng freshness contract như serving.

### 14.4. Point-in-time invariants

1. Eligibility của query tính từ lịch sử có trước query, không phải eligibility cuối dataset.
2. Long-term profile chỉ chứa sessions đã final và đã publish trước query.
3. Co-visitation/category/brand/trending candidates chỉ dùng dữ liệu đã available trước query.
4. Product chưa first-seen tại query không được có trong candidate set.
5. Không chèn future positive vào candidate set để làm đẹp Recall/NDCG evaluation.
6. Không dùng model được train bằng labels chưa mature tại model publication time.
7. Feature vectors đã capture không được join lại với current tables sau này rồi gọi là point-in-time correct.
8. Mọi query có `t+H > label_observed_until` được đánh dấu censored, không tự gán tất cả negatives.

### 14.5. Capture và lưu trữ

- Query row giữ user/session features và immutable version refs một lần/query.
- Candidate rows giữ candidate-dependent numeric features, product feature/reference versions và retrieval provenance.
- Capture trực tiếp đủ numeric feature values khi replay/live logging là đường mặc định dễ audit. Chỉ dùng late materialization qua refs nếu historical child versions thực sự bất biến và tái lập được.
- Không tạo snapshot mọi user mỗi giờ. Chỉ tạo profile version khi source content/eligibility/window membership thay đổi; confidence có thể tính lazy từ reference masses.
- Giới hạn pending label state bằng horizon; lưu query/horizon index trên disk khi cần. Không giữ mọi query × candidate trong Python RAM suốt replay.
- Labels có thể tính distributed bằng range join trên captured query IDs và purchase projection sau khi capture hoàn tất; điều này không gây feature leakage. Không bắt buộc materialize hàng triệu per-query timer objects.
- Khi correction làm thay đổi labels, tạo label/dataset version mới. Không mutate âm thầm một benchmark frozen đã báo cáo.

Replay iterator phải đọc sorted partitions/batches hoặc k-way merge bằng bộ nhớ có bound. All-user activity index có thể dùng disk-backed local state (ví dụ SQLite chuẩn của Python) thay vì dictionary chứa mọi user/history trong RAM; đây là implementation detail, không thêm database service. Current active-session state cũng cần spill/cleanup và đo peak memory. Không dùng `toPandas()` toàn bộ input hoặc giữ mọi historical profile version trong process.

### 14.6. Time split và sampling

Split theo query event time thành train -> validation -> test. Cần đủ warmup history trước train; báo tỷ lệ sessions/user chưa đủ lịch sử ở dataset head.

- Mọi train query phải có horizon kết thúc trước validation boundary.
- Mọi validation query dùng để chọn model phải có horizon mature trước test boundary/model publication.
- Purge queries có label horizon crossing boundary; không random split candidate rows.
- Toàn bộ candidates của cùng query ở cùng split và contiguous khi fit.
- Người dùng được xuất hiện ở nhiều split vì đây là temporal recommendation; không dùng user holdout để thay thế temporal evaluation.
- Chọn nguyên query groups bằng stable hash để đáp ứng row budget. Nếu stratify theo eligibility/activity, lưu inclusion probability và báo cohort coverage.
- Mặc định không thêm hard negatives từ future catalogue và không dùng positive injection ở cả train/eval. Nếu thử sampling negatives thêm sau này phải là policy version riêng.
- Rolling train mặc định 28 ngày; 3 ngày validation và 3 ngày test chỉ là default. Nếu dữ liệu chưa đủ, CLI fail rõ hoặc dùng explicit config cho smoke fixture, không âm thầm đổi thành random split.

## 15. LightGBM training, model registry và evaluation

### 15.1. Training contract

```python
model = LGBMRanker(
    objective="lambdarank",
    metric="ndcg",
    n_estimators=500,
    learning_rate=0.05,
    num_leaves=31,
    max_bin=127,
    force_col_wise=True,
    histogram_pool_size=256,
    n_jobs=4,
    random_state=20261129,
    label_gain=[0, 1],
)
# X/y đã sort theo query_id; group là số rows của từng query, tổng group == len(X).
# fit(..., group=train_group, eval_group=[valid_group],
#     eval_at=[10, 20], callbacks=[early_stopping(50)])
```

Code triển khai phải truyền đủ `eval_set`, `group`, `eval_group` và dùng API callbacks đúng phiên bản đã pin. Không dùng `scale_pos_weight` như cách giải quyết mặc định cho LambdaRank.

Không dùng test set cho early stopping hoặc chọn hyperparameters. Nếu không có groups có relevance khác nhau, fail với diagnostic thay vì xuất một model được gọi là đã học ranking.

LightGBM sklearn API không tự train out-of-core trên nhiều Parquet batches. Thiết kế training set phải nằm trong memory budget sau materialization/binning, hoặc dùng phương án binary Dataset được kiểm chứng. Không lặp `fit` trên từng chunk rồi gọi đó là cùng một training objective.

Ước lượng trước khi train:

```text
raw_dense_bytes = n_rows * n_numeric_features * 4
```

Đây chỉ là lower-bound cho float32 matrix; còn DataFrame/Arrow conversion, label/group arrays, binned Dataset và model overhead. Xác nhận RSS thực tế bằng benchmark nhỏ, chọn safe headroom factor dựa trên đo đạc. Nếu vượt budget, chọn ít nguyên query groups hơn theo policy, giữ đủ feature groups và candidate semantics.

Parquet là format lưu trữ; chunked đọc giúp ETL nhưng không tự bảo đảm final training memory nhỏ. Giải phóng Spark process/cache trước training mode nếu cần; không chỉ `unpersist()` rồi cho rằng JVM đã trả hết heap cho host.

### 15.2. Model artifacts

Mỗi model version có:

- LightGBM model file, checksum và dependency versions.
- `feature_schema.json` với feature order/dtype/missing policy/schema hash.
- Config/candidate/query/label policy versions, Silver snapshot và feature bundle references.
- Training/validation ranges, horizon, label observation cutoff và query-group counts.
- Evaluation JSON/Markdown, cohort metrics, memory/runtime statistics.
- Status `TRAINED`, `VALIDATED`, `ACTIVE`, `REJECTED` hoặc `RETIRED`.

Publish artifact hoàn tất trước khi đổi active pointer. API reload model an toàn, kiểm tra checksum/schema hash; nếu fail giữ model cũ. Không load model cho mỗi request. Có endpoint health riêng cho model loaded/schema compatibility.

Trong accelerated replay có thể chưa train xong model cho mỗi simulated day. Khi đó dùng model cuối đã available và ghi model age; không gán model cuối ngược về các ngày trước.

### 15.3. Metrics bắt buộc

| Metric | Định nghĩa / yêu cầu |
| --- | --- |
| Candidate Recall@200 | Trong queries có future eligible positives, tỷ lệ positives có trong generated candidates, trước rerank. |
| End-to-end Recall@20 | Positives xuất hiện trong top 20; denominator là toàn bộ eligible positives, không chỉ positives đã retrieve được. |
| End-to-end NDCG@20 | IDCG tính trên full eligible target set tại cutoff; không chỉ trên positive candidates còn lại. |
| Conditional rerank NDCG@20 | Diagnostic riêng trên candidates; luôn đặt tên rõ để không nhầm end-to-end quality. |
| Profile coverage | Tỷ lệ users eligible và tỷ lệ queries/purchases thuộc nhóm eligible. |
| Fallback/candidate coverage | Queries cần fallback, query không có đủ candidates, item coverage. |
| No-positive/censoring rate | Tách không có future purchase, censored horizon và retrieval miss. |
| Freshness/latency | Event observed -> snapshot visible; API p50/p95/p99; feature/index/model age. |

Báo cohort ít nhất: new/noneligible/eligible users; sessions có/không có cart tại cutoff; repeat vs first-in-window target items. Báo macro theo query và macro theo user để high-frequency users không che kết quả.

Với query không có eligible positives, không gán NDCG=1. Báo số lượng riêng; primary Recall/NDCG trên queries có positives. Đây là offline relevance evaluation, không phải bằng chứng recommendation gây tăng conversion.

Baselines/ablations cùng temporal split và query/target policy:

1. Global/category popularity.
2. Session co-visitation retrieval + heuristic ranking.
3. LightGBM chỉ session/product/retrieval features.
4. Full LightGBM thêm long-term profile và price/repeat/confidence.
5. Bỏ session normalization hoặc bỏ decay, mỗi lần một thay đổi.
6. Eligibility thresholds và co-visitation context 10/20/full trên cùng sample phù hợp.

Không đặt một ngưỡng chất lượng tùy ý rồi khẳng định phải đạt. Report actual metrics và confidence intervals bằng bootstrap theo user khi sample đủ; quality gate so với baseline cấu hình, không che regression.

## 16. Incremental execution, correction và publication

### 16.1. Một refresh run

CLI `refresh --as-of T` thực hiện dưới single-writer lock:

```text
resolve fixed input versions and safe frontier
persist run manifest + affected entities + base output versions
read Silver CDF interval [last_committed+1, pinned_end] inclusive
normalize insert/delete/update preimage/update postimage into old/new affected keys
include pending session finalization and scheduled expiry even when CDF is empty
refresh canonical session summaries/items/tombstones
replace touched activity buckets; handle expiring days/users
bootstrap promoted users; rebuild touched user preference buckets
refresh eligible user profiles and demotions
refresh touched product buckets/features/reference
apply idempotent absolute pair-daily updates from pinned base + signed deltas
write immutable profile/reference versions and output-version manifest
mark Gold bundle READY
materialize changed serving rows in one PostgreSQL transaction
advance active feature bundle pointer and materializer checkpoint atomically
mark run PUBLISHED; only now advance consumed CDF cursor
```

24-hour index/model jobs dùng cùng locking/frontier discipline, nhưng có version riêng. Profile refresh không phải chờ model train để publish.

CDF start/end version là inclusive. Sau success lưu end version; lần sau bắt đầu end+1. Bootstrap phải chốt một Silver snapshot V, build từ V rồi resume CDF V+1; không cộng snapshot lần thứ hai.

### 16.2. Retry và missing-output correctness

- `run_id` deterministic từ pipeline identity, input range, as-of, config/schema versions; timestamp log không nằm trong identity.
- Persist affected old/new keys **trước khi mutate outputs**, đặc biệt old session keys, old dates và eligibility transitions.
- Retry đọc lại pinned source/base versions; không dùng current target đã mutate một phần làm base để cộng delta lần nữa.
- Mỗi MERGE source có tối đa một row/key; duplicate phải được aggregate/dedup trước MERGE.
- Stage checkpoint chỉ advance sau khi outputs stage đủ và manifest ghi version thành công.
- Có tombstone/delete cho keys không còn contribution. Recompute ra zero rows không có nghĩa giữ nguyên old target rows.
- Delta transactions theo từng table không tự trở thành một transaction across mọi bảng. Reader chỉ dùng versions trong bundle manifest đã READY/PUBLISHED.
- Một active writer/pipeline lease; writer khác fail hoặc chờ. Không cho hai runs dùng cùng base rồi overwrite lẫn nhau.
- Giữ source/base versions cần cho unfinished runs; compaction/VACUUM không xóa chúng. Retention phải lớn hơn recovery budget. CDF mất lịch sử thì yêu cầu explicit rebuild mới, không âm thầm skip gap.

### 16.3. Silver corrections

Silver hiện insert-only theo ID. Recommendation consumer vẫn phải hỗ trợ update/delete CDF để test và sẵn sàng cho correction workflow.

Nếu bổ sung correction command, đưa vào cùng ownership module của Silver, validate old/new record, expected version và ghi audit reason. Không giả định producer gửi lại same event ID có updated payload sẽ tự thay Silver. Không đổi dedup insert thành blind last-arrival-wins update vì outbox retries không phải corrections.

Correction tests dùng isolated Delta fixtures. Không xóa/sửa production-like historical data để chạy kiểm thử.

### 16.4. Serving publication

PostgreSQL batch materialization dùng staging/batched writes và một transaction để cập nhật changed rows, deletions, immutable profile versions cần thiết và `active_feature_bundle` pointer. Không giữ cả dataset trong RAM để mở một transaction.

API fetch toàn bộ context/candidates/features trong một database snapshot (`REPEATABLE READ`, read-only) hoặc cơ chế tương đương đã test. Như vậy một request không lấy profile trước commit rồi product features sau commit ngoài ý muốn.

Unchanged entity có thể giữ version cũ, nhưng bundle manifest ghi đúng mapping/coverage. Không bắt copy toàn bộ users/products chỉ để mọi row có cùng version string.

## 17. PostgreSQL và FastAPI serving

### 17.1. Tables/indexes

Migration mới `deploy/postgres/init/02_recommendation_tables.sql` hoặc migrations directory tương thích project. Vì Docker init scripts không tự chạy lại trên volume cũ, phải có script apply migration idempotent cho database đang tồn tại.

| Serving table | Key / index cần có |
| --- | --- |
| `reco_rt_session` | PK `user_id`; session key/revision, last event, compact feature payload, recent items. |
| `reco_rt_trending` | PK `(scope_type,scope_key,product_id)`; index theo scope và rank. |
| `reco_user_profile` | PK `user_id`; eligibility deadline, profile version, sparse JSONB payload hoặc indexed children. |
| `reco_product` | PK `product_id`; category/brand indexes, feature/reference versions, known/active state. |
| `reco_category_candidates` | PK `(category_key,rank)` và unique `(category_key,product_id)`. |
| `reco_brand_candidates` | PK `(brand_key,rank)` và unique `(brand_key,product_id)`. |
| `reco_item_neighbors` | PK `(index_version,source_item,target_item)`; index `(index_version,source_item,rank)`. |
| `reco_control` | Active bundle/index/model IDs, data clock/frontier và stage status. |
| `reco_projection_offsets` | PK `(consumer_group,topic,partition)`; committed DB projection offsets. |

Chỉ load toàn bộ sparse profile của một user mỗi request; JSONB phù hợp khi nhỏ và được đo. Nếu profile quá lớn, dùng child tables và batch lookup cho candidate category/brand/item keys. Không giới hạn offline profile còn Top 5 để né vấn đề storage.

Category/brand candidate lists materialize theo product feature refresh; co-visitation Top-K theo daily schedule. API không scan mọi product để tìm top popularity.

### 17.2. API contract

```http
GET /v1/recommendations?user_id=101&limit=20
GET /health/live
GET /health/ready
GET /v1/recommendation/status
```

Response minh họa:

```json
{
  "request_id": "...",
  "user_id": 101,
  "data_as_of": "2019-10-08T12:00:00Z",
  "model_version": "...",
  "feature_bundle_version": "...",
  "neighbor_index_version": "...",
  "profile_used": true,
  "fallback_reason": null,
  "items": [
    {"product_id": 123, "score": 0.71, "sources": ["covisitation", "category"]}
  ]
}
```

Rank score không phải probability. Metadata debug version fields có thể sau debug flag trong UI, nhưng API/log cần giữ provenance.

Rules:

- Validate user ID và limit; limit tối đa theo config. Unknown user vẫn được trending fallback.
- Không nhận arbitrary historical `as_of` rồi dùng current tables để giả làm historical recommendation. Historical queries dùng replay adapter/CLI riêng.
- Replay demo dùng server-controlled data clock từ `reco_control`; live mode dùng business clock đã định nghĩa. Wall-clock health/freshness vẫn báo riêng.
- Profile hết `eligibility_valid_until`, stale session hoặc schema/model incompatibility phải có fallback reason rõ.
- Nếu model chưa có: retrieval/fusion heuristic fallback, trả `model_version=null`; không nói đang dùng trained ranker.
- Nếu DB thiếu product rows, bỏ candidates không hợp lệ và refill trong budget; không trả phantom items.
- Log request latency, feature ages, candidate counts và source shares. Query training logs chỉ lưu theo policy để kiểm soát dung lượng.
- Connection pool có bound; API mặc định 1 worker trên local host. Reload model với atomic in-process pointer và reference lifecycle.

## 18. File/module plan cho Codex

Đây là cấu trúc đề xuất cần tạo; các file sau **chưa tồn tại tại commit đã đọc**. Có thể gộp module nhỏ, nhưng giữ rõ ownership và interfaces.

```text
configs/recommendation.yaml
recommendation/__init__.py
recommendation/config.py
recommendation/contracts.py
recommendation/time_utils.py
recommendation/session_reference.py
recommendation/profile_math.py
recommendation/retrieval.py
recommendation/features.py
recommendation/feature_schema.py
recommendation/stores/base.py
recommendation/stores/replay.py
recommendation/stores/postgres.py
recommendation/batch/runner.py
recommendation/batch/sessions.py
recommendation/batch/activity.py
recommendation/batch/profiles.py
recommendation/batch/products.py
recommendation/batch/covisitation.py
recommendation/batch/manifests.py
recommendation/replay.py
recommendation/labels.py
recommendation/train.py
recommendation/evaluate.py
recommendation/materialize.py
recommendation/projection_consumer.py
recommendation/scheduler.py
recommendation/api.py
recommendation/cli.py
flink-recommendation/pom.xml
flink-recommendation/src/main/java/.../RecommendationJob.java
flink-recommendation/src/main/java/.../SessionOperator.java
flink-recommendation/src/test/java/.../SessionOperatorTest.java
deploy/postgres/init/02_recommendation_tables.sql
scripts/run_recommendation.sh
scripts/setup_recommendation.sh
scripts/benchmark_recommendation.sh
requirements-recommendation.txt
tests/recommendation/
docs/RECOMMENDATION_IMPLEMENTATION.md
docs/RECOMMENDATION_RUNBOOK.md
```

Dependencies mới chỉ thêm những gì cần: LightGBM, NumPy, PyArrow, FastAPI, Uvicorn, psycopg/pool, YAML loader và test utilities. Pin versions sau khi kiểm tra runtime thực tế; không overwrite requirements hiện có hoặc cài PySpark major khác với Spark được project dùng.

Nếu test suite hiện tại phụ thuộc Spark trong `tests/conftest.py`, tách marker/unit fixtures để pure math tests chạy được mà không cần start cả Docker stack.

Artifacts runtime dùng `ECOMMERCE_LAKEHOUSE_ROOT/gold_ml/`, `models/`, `logs/`, checkpoints riêng. Thêm ignore cho binary models/build outputs nếu chưa có. Không commit data hoặc credentials.

## 19. Resource modes trên WSL 11 GB

Không giả định chỉ giảm `num_leaves` là chạy được cả Oracle + Kafka + Flink + ba Spark apps + LightGBM.

Implement các mode và báo trạng thái rõ:

| Mode | Chạy gì | Freshness / giới hạn |
| --- | --- | --- |
| `reco-backfill` | Một Spark application, PostgreSQL khi cần materialize; services không cần được dừng có kiểm soát | Tạo/reconcile Gold từ Silver hiện có; không bắt đi qua Oracle để replay lại tất cả. |
| `reco-train` | Replay/training tuần tự, API tùy budget; Spark process được giải phóng trước fit nếu cần | Model cũ tiếp tục phục vụ nếu API còn chạy; không claim mọi realtime path vẫn active. |
| `reco-online` | Kafka, Flink reco, projection consumer, PostgreSQL, API; Oracle/outbox khi cần ingest | Session/trending live; long-term batch freshness phụ thuộc refresh schedule đang được bật. |
| `reco-refresh` | Pause/resume những job cần thiết, chạy catch-up ingestion/Gold/materialization một lần | Nếu phải pause Flink, công khai khoảng stale; resume từ checkpoint/offset, không drop Kafka backlog. |
| `reco-integrated` | Ingestion tối ưu + Flink + ML refresh liên tục, không overlap training/backfill | Chỉ đánh dấu supported trên 11 GB sau khi benchmark. Có thể cần thêm RAM. |

Staggered modes giữ đủ feature groups nhưng không bảo đảm session freshness 5 giây trong khoảng pause. Không quảng cáo staggered demo như hệ thống continuous end-to-end đáp ứng mọi SLA.

Để thử integrated mode, ưu tiên hợp nhất Bronze/Silver/current-Gold streaming queries trong một SparkSession hoặc dùng coordinated `availableNow` catch-up trong refresh mode, với checkpoints tách biệt và regression tests. Đây là thay đổi ingestion đáng kể; không vừa sửa vừa xóa checkpoints cũ. Kiểm tra Bronze -> Silver ordering/catch-up khi các stages không chạy đồng thời.

Tắt UI phụ như Kafdrop/Grafana khi không dùng có thể tiết kiệm RAM; payment/fraud jobs là optional runtime workload trong recommendation benchmark, phải ghi rõ có bật không. Không xóa chức năng khỏi source.

Preflight đo host available RAM, Docker memory và process RSS; giữ tối thiểu khoảng 2 GB headroom cấu hình. Nếu không đủ thì job chờ/fail với hướng dẫn mode, không tự bật swap rồi coi là pass. Heap limit không phải total RSS; RocksDB/state/checkpoints còn dùng native memory và disk.

Candidate/query caps phải áp dụng từ trước khi feature matrix bùng nổ. Không collect toàn bộ `20M events` thành Pandas. Raw events 20M không đồng nghĩa 20M training rows; `queries × candidates` mới là biến cần theo dõi.

## 20. CLI/runbook contract

Các lệnh dưới đây là **interfaces cần implement**, không phải khẳng định chúng đã tồn tại. Mỗi lệnh có `--help`, structured logs, nonzero exit khi fail, `--config` và `--dry-run` cho mutations phù hợp.

```bash
# Inspect schema, coverage, CDF, data range, dependencies, RAM; không mutate dữ liệu.
python -m recommendation.cli inspect --config configs/recommendation.yaml

# Bootstrap từ Silver snapshot đã pin, không reset ingestion.
python -m recommendation.cli backfill \
  --config configs/recommendation.yaml --as-of 2019-10-08T00:00:00Z

# Incremental refresh + expiry, retry-safe.
python -m recommendation.cli refresh \
  --config configs/recommendation.yaml --as-of 2019-10-08T01:00:00Z

# Build immutable neighbor index từ statistics đã publish.
python -m recommendation.cli build-index \
  --config configs/recommendation.yaml --as-of 2019-10-09T00:00:00Z

# Historical replay; ngày minh họa phải đổi theo coverage thực tế.
python -m recommendation.cli replay \
  --config configs/recommendation.yaml \
  --from 2019-10-01T00:00:00Z --to 2019-11-15T00:00:00Z \
  --dataset-version example-v1

python -m recommendation.cli finalize-labels \
  --config configs/recommendation.yaml --dataset-version example-v1

python -m recommendation.cli train \
  --config configs/recommendation.yaml --dataset-version example-v1

python -m recommendation.cli evaluate \
  --config configs/recommendation.yaml \
  --dataset-version example-v1 --model-version MODEL_VERSION

python -m recommendation.cli materialize \
  --config configs/recommendation.yaml --bundle-version BUNDLE_VERSION

python -m recommendation.cli serve --config configs/recommendation.yaml
python -m recommendation.cli project-stream --config configs/recommendation.yaml
python -m recommendation.cli schedule --config configs/recommendation.yaml
```

Runbook phải có commands thật để build/submit Flink JAR, migration database đang có volume, initialize topics, switch modes, check lag, stop/resume, replay failed run và rollback active model/bundle. Dùng PID/job IDs do module quản lý; không thêm broad `pkill` có thể dừng nhầm công việc khác.

Không chạy `reset_kafka.sh`, `reset_oracle*.sh`, `TRUNCATE`, xóa lakehouse/checkpoints hoặc `docker compose down -v` như bước cài đặt recommendation.

## 21. Kiểm thử bắt buộc và acceptance criteria

Các tests dưới đây bảo vệ những lỗi có thể làm sai feature/đánh giá; không cần viết tests chỉ kiểm tra tên file hoặc lặp nguyên implementation.

### 21.1. Pure reference tests, không cần Docker

1. Session gap 29:59/30:00/30:01, multi-day session và source session ID thiếu/reuse.
2. Duplicate event ID không thay counts, preferences, purchase labels hoặc current cart.
3. Session normalization: lặp cùng view nhiều lần không làm session áp đảo; q sum bằng 1 khi có known metadata.
4. Daily exponential factorization khớp direct session-sum tại nhiều query times, bao gồm current day và midnight expiry.
5. Lazy decay: normalized affinity giữ nguyên khi không có event mới; evidence/confidence giảm.
6. Eligibility promotion bootstrap chứa cả lịch sử trước promotion; demotion/expiry không cần new event.
7. Midnight active days đúng 2 ngày trong khi session count vẫn 1.
8. Purchase-window repeat semantics khi first purchase hết hạn; late insert/delete sửa interval và recency đúng.
9. Missing category/brand/price không gây division-by-zero hoặc biến unknown thành preference mạnh.
10. Shared retrieval/feature core tạo cùng vector trên replay adapter và serving fixture adapter.

### 21.2. Spark/Delta integration tests trên fixtures nhỏ

11. Full recomputation oracle so với incremental append/correction/delete/expiry: integer exact, float `rtol=1e-6`, `atol=1e-8` hoặc tolerance giải thích được theo dtype.
12. CDF updates chạm cả old/new user, product và dates; xóa contribution cuối không để stale target row.
13. Retry sau crash giữa session/activity/profile/pair stages cho cùng logical outputs, không double count và không thêm semantic versions vô ích.
14. Pair correction làm session merge/split: old edges được thu hồi, new edges và node supports khớp full recompute.
15. Bootstrap V rồi CDF V+1 không bỏ sót/đếm lại snapshot. CDF gap/expired versions phải fail rõ.

### 21.3. Flink/PostgreSQL/API integration

16. Out-of-order + late bridge merge, event quá muộn side output, restore checkpoint và duplicate outbox messages.
17. Current-cart state theo event key; view sau cart không tự remove; purchase/remove đến muộn xử lý đúng.
18. Kafka message replay sau DB commit trước offset commit không nhân đôi snapshot/trending.
19. Concurrent API read và bundle materialization không thấy mixed partial bundle; schema mismatch giữ model cũ/fallback.
20. Unknown/noneligible/stale/expired profile đều trả hợp lệ với fallback reason và không query raw history.

### 21.4. Leakage và ML tests

21. Thêm một future event/product sau cutoff không thay candidate/features/query eligibility trước cutoff.
22. Full-session future purchase không xuất hiện trong prefix features; neighbor index/reference future version bị từ chối.
23. Positive ngoài generated candidates vẫn tính là retrieval miss; không được biến mất khỏi end-to-end metric denominator.
24. Censored query không bị gán negative; split purge đúng horizon; label chưa mature không được train tại thời điểm đó.
25. LambdaRank groups contiguous, sum(group)=row count, model artifact reload cho đúng feature order và deterministic scores trong tolerance.

Leakage test phải assert feature/candidate content trước cutoff, không chỉ assert timestamp columns nhỏ hơn cutoff.

## 22. Benchmark và báo cáo kết quả

Chạy theo mức tăng dần: deterministic fixture -> khoảng 100k events -> 1M events -> dataset đầy đủ nếu tài nguyên cho phép. Sample thời gian liên tục, có warmup, không random rows phá sessions. Ghi dataset hash/range, commit, config và services đang chạy.

| Nhóm | Metrics cần ghi |
| --- | --- |
| Ingestion | Oracle/outbox throughput, Kafka lag, Silver throughput/latency; phân biệt bottleneck upstream với ML. |
| Batch | Wall time/stage, data/files scanned, affected entity counts, shuffle/spill, peak driver/executor RSS. |
| State | Active/revisable sessions, per-session item count tails, RocksDB/disk size, checkpoint duration/restore time. |
| Storage | Summary/items, sparse profiles, pair statistics, immutable versions, query/features/labels, active vs retained files. |
| Training | Queries, candidates distribution, actual rows/features, positive groups, peak RSS, conversion/binning/train time. |
| Serving | p50/p95/p99, DB query count/request, candidate source counts, fallback rates, model/schema versions. |
| Quality | Metrics và cohorts ở mục 15, các ablations cùng temporal protocol. |

Compare full recompute baseline và incremental trên cùng input/cutoff. Tối ưu exact phải khớp output trong tolerance; tối ưu thay đổi thuật toán như context window, candidate cap, training sampling phải có quality measurements riêng.

Mục tiêu local để kiểm tra, chưa phải kết quả đạt được: session snapshots publish khoảng 5 giây sau event đã được xử lý; API p95 < 300 ms ở concurrency 1-5; hourly refresh kịp chu kỳ ở tốc độ replay được chọn; không OOM và có headroom. Window finality/lateness làm long-term profile chậm hơn realtime session features, phải báo rõ.

Nếu không đạt trên 11 GB: báo stage, peak RSS, config và mode gây vượt; thử giảm training queries, cải thiện IO/layout, giảm services không cần và điều phối tuần tự. Giữ feature groups. Không tự kết luận 20M events quá lớn hoặc kiến trúc chạy tốt nếu chưa đo.

## 23. Thứ tự triển khai và Definition of Done

| Milestone | Công việc | Gate trước khi tiếp tục |
| --- | --- | --- |
| M0 | Inspect repo/data/runtime; config, contracts, pure reference math, schema migrations | Báo đúng clock/price/schema/coverage; không thay data cũ. |
| M1 | Canonical sessions/items, activity index, eligibility lifecycle, incremental manifests | Full vs incremental và retry tests pass. |
| M2 | Daily preference stats, category/brand/price/repeat profiles, expiry và bootstrap | Feature correctness và missingness tests pass. |
| M3 | Product reference/features, co-visitation, shared retrieval và feature registry | Candidate provenance và pair correction tests pass. |
| M4 | Historical replay, label maturity, temporal splits, LightGBM, evaluation/registry | Leakage tests pass; có baseline và actual metrics. |
| M5 | Flink session/trending job, consumer projection, FastAPI và atomic publication | Checkpoint/duplicate/read-consistency tests pass; request end-to-end thực sự chạy. |
| M6 | Scheduler, resource modes, integration, benchmark/runbook | Báo supported modes, freshness thực tế, RAM/latency và mọi limitation còn lại. |

M5 có thể phát triển sớm hơn nếu cần kiểm tra integration, nhưng không bỏ qua correctness gates của M1-M4. Tất cả milestone nằm trong phạm vi cuối; đừng kết thúc ở M1 rồi gọi hoàn thành recommendation.

Definition of Done:

- Implement đủ feature groups và candidate sources trong config mặc định.
- Có một lệnh smoke chạy fixture từ events tới API/model output, không cần full dataset.
- Có thực thi trên Silver thật nếu môi trường dữ liệu cho phép, kèm số liệu thật; unavailable tests phải ghi chính xác lý do.
- Chứng minh retry/correction/expiry không làm drift khỏi full recomputation trên fixtures.
- Historical training/evaluation không dùng future profiles/index/catalog/labels.
- Training nằm trong budget đã đo hoặc fail trước khi OOM với diagnostic rõ.
- API xử lý cả user eligible và noneligible; có model fallback và provenance.
- Existing payment/analytics tests còn pass hoặc có giải thích thay đổi contract được kiểm chứng.
- Có README/runbook, schema migration cho volume cũ, sample config, model/evaluation manifests và hướng rollback.
- Không gọi mọi mode là realtime nếu có pause/stale intervals; không báo test chưa chạy là đã pass.

## 24. Prompt giao việc trực tiếp cho Codex

Có thể gửi toàn bộ file này cho Codex cùng đoạn sau:

> Hãy triển khai đầy đủ hệ thống recommendation theo tài liệu này trong repository hiện tại. Đọc AGENTS.md, source và trạng thái git trước; đối chiếu khác biệt so với commit được tài liệu tham chiếu. Tái sử dụng stack đang có và giữ nguyên feature groups; không chuyển thành bản Lite. Thực hiện theo milestones, tạo code/migrations/config/tests/runbook thật, chạy kiểm thử phù hợp và tiếp tục đến khi hoàn thành phạm vi có thể thực thi. Dùng dữ liệu Silver có sẵn để phát triển, không reset Oracle/Kafka/lakehouse/checkpoints. Những lựa chọn mặc định trong tài liệu đã được chốt để bạn có thể làm việc; chỉ hỏi khi có quyết định thực sự bị thiếu và chặn triển khai. Nếu môi trường thiếu dữ liệu/runtime, vẫn hoàn thiện implementation, fixture tests và commands; nêu rõ phần chưa kiểm chứng. Báo file đã thay đổi, kết quả kiểm thử, số liệu thực đo và limitations. Không chỉ trả một kế hoạch hoặc pseudo-code.

## 25. Tài liệu kỹ thuật và phạm vi bằng chứng

Các link sau là tài liệu kỹ thuật để kiểm tra API/semantics; phần `stable` có thể khác version repository, vì vậy ưu tiên tài liệu tương ứng version đã pin khi coding.

- Repository/branch: <https://github.com/0607nguyenthephuong-rgb/ecommerce-realtime-analytics/tree/feature/flink-fast-path>
- Flink windows, lifecycle, late firings và session merging: <https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/operators/windows/>
- Flink watermarks và idle sources: <https://nightlies.apache.org/flink/flink-docs-stable/docs/dev/datastream/event-time/generating_watermarks/>
- Delta CDF, preimage/postimage, inclusive ranges và retention: <https://docs.delta.io/delta-change-data-feed/>
- Delta MERGE semantics và dedup: <https://docs.delta.io/delta-update/>
- Delta streaming và idempotent writes: <https://docs.delta.io/delta-streaming/>
- Delta partitioning/small files: <https://docs.delta.io/best-practices/>
- LightGBM parameters, histogram memory và ranking objective: <https://lightgbm.readthedocs.io/en/stable/Parameters.html>
- LGBMRanker groups/eval groups và API: <https://lightgbm.readthedocs.io/en/stable/pythonapi/lightgbm.LGBMRanker.html>

Tài liệu đầu vào chưa cung cấp danh mục paper và mapping feature-to-paper đầy đủ. Không bịa trích dẫn hoặc gọi threshold/heuristic cụ thể là kết quả đã được paper bảo đảm. Session normalization, time decay, implicit ranking và sparse/incremental aggregation ở đây là những lựa chọn được định nghĩa cụ thể để implement và đánh giá.
