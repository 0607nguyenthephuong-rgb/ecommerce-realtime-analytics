# Demo UI

Một trang duy nhất trình bày cả dự án cho người xem: kiến trúc, luồng 1 (thanh toán và gian lận realtime với Flink), luồng 2 (gợi ý sản phẩm), kết quả mô hình, dữ liệu lakehouse và vận hành.

## Chạy

    pip install -r ui/requirements-ui.txt
    uvicorn ui.app:app --port 8088

Mở http://localhost:8088. Trang tự hiện thành phần nào đang chạy; mục "Vận hành" có lệnh bật từng thành phần.

| Trang | Cần chạy |
|---|---|
| Kiến trúc, Mô hình, Dữ liệu, Vận hành | PostgreSQL (các tệp model nằm trong `models/recommendation/`) |
| Luồng 1 · Realtime | `bash scripts/mode.sh demo` (Oracle, Kafka, Flink); bảng "Mô phỏng giao dịch" ghi vào Oracle |
| Luồng 2 · Gợi ý | `python -m recommendation.cli serve` (API cổng 8000); nút "xem/giỏ/mua" cần thêm `python -m recommendation.online_consumer` |

Biến môi trường: `ECOMMERCE_PG_DSN` (Postgres, mặc định cổng 5433), `RECO_API_URL` (mặc định http://127.0.0.1:8000), `FLINK_URL` (mặc định http://127.0.0.1:8081).

Giao diện gọi API gợi ý qua đường `/reco/...` của chính ứng dụng này nên không cần CORS. Sự kiện mô phỏng ở trang gợi ý mang giờ theo đồng hồ dữ liệu (`data_as_of`), không phải giờ thật; xem README gốc để biết lý do.
