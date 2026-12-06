# Demo UI

Một ứng dụng web (FastAPI + HTML/CSS/JS thuần, không cần build) trình bày cả dự án cho người xem: kiến trúc, Luồng 1 (thanh toán và gian lận realtime với Flink), Luồng 2 (gợi ý sản phẩm), kết quả mô hình, dữ liệu lakehouse và vận hành.

## Chạy

    pip install -r ui/requirements-ui.txt
    uvicorn ui.app:app --port 8088

Mở http://localhost:8088. Thêm `--reload` khi đang sửa giao diện.

| Trang | Cần chạy |
|---|---|
| Kiến trúc, Mô hình, Dữ liệu, Vận hành | PostgreSQL (các tệp model nằm trong `models/recommendation/`) |
| Luồng 1 · Realtime | `bash scripts/mode.sh demo` (Oracle, Kafka, Flink); bảng "Mô phỏng giao dịch" ghi vào Oracle |
| Luồng 2 · Gợi ý | `python -m recommendation.cli serve` (API cổng 8000); nút Xem/Giỏ/Mua và "Chạy thử một phiên mua sắm" cần thêm `python -m recommendation.online_consumer` |

Biến môi trường: `ECOMMERCE_PG_DSN` (Postgres, mặc định cổng 5433), `RECO_API_URL` (mặc định http://127.0.0.1:8000), `FLINK_URL` (mặc định http://127.0.0.1:8081).

## Các trang

- **Kiến trúc tổng quan:** sơ đồ hai luồng, mỗi khối có chấm trạng thái. Xanh: đang chạy. Vàng: tắt có chủ đích (Flink/Grafana/relay và Spark thay nhau vì giới hạn RAM, xem `scripts/mode.sh`). Đỏ: lẽ ra phải chạy nhưng chưa chạy. Khối "Gói đặc trưng" kiểm tra bundle và chỉ mục đang nạp trong `reco_control`.
- **Luồng 1:** lập bảng giao dịch (1 đến 9999 dòng, sinh ngẫu nhiên theo phiên với nhịp tự nhiên), chỉnh tay, rồi bấm Mô phỏng. Có khoảng thời gian 5 phút đến 30 ngày, nút xóa lịch sử (`TRUNCATE rt_payment_minute, fraud_alerts`). Trang làm mới mỗi 2 giây, 1 giây khi đang mô phỏng; số liệu chỉ hiện sau khi cửa sổ Flink 5 giây đóng, nên độ trễ 5 đến 10 giây là của pipeline.
- **Luồng 2:** hai chế độ. *Khách quen* (hồ sơ dài hạn từ Spark cộng phiên realtime) và *Khách mới* (chưa có lịch sử, bắt đầu từ sản phẩm thịnh hành). Gồm dải 4 bước pipeline (truy hồi, chấm điểm, lọc ngưỡng, hiển thị), thẻ sản phẩm với xác suất đã hiệu chuẩn và nguồn gợi ý, "Vì sao gợi ý?" (giá trị SHAP của LightGBM), mũi tên đổi thứ hạng sau mỗi hành vi, khối so sánh hai chế độ và thanh trượt `min_probability`.
- **Mô hình và đánh giá, Dữ liệu và lakehouse, Vận hành:** đọc từ `models/`, delta log và PostgreSQL; Vận hành có lệnh bật từng thành phần.

Giao diện gọi API gợi ý qua đường `/reco/...` của chính ứng dụng này nên không cần CORS. Sự kiện mô phỏng ở trang gợi ý mang giờ theo đồng hồ dữ liệu (`data_as_of`), không phải giờ thật; xem README gốc để biết lý do. Danh sách khách quen chỉ gồm người dùng có từ 1 phiên hoàn tất trở lên; khách mới tạo từ UI vẫn được worker ghi hồ sơ rỗng nhưng bị lọc khỏi danh sách.
