# Realtime dashboard

Hiển thị dữ liệu Flink fast path (bảng `rt_payment_minute`, `fraud_alerts`) từ Postgres.

## Chạy
Cần stack đang chạy (xem README gốc): `bash scripts/mode.sh demo` và `python scripts/gen_demo_traffic.py`.

    pip install -r ui/requirements-ui.txt
    uvicorn ui.app:app --port 8088

Mở http://localhost:8088. Đổi kết nối Postgres bằng biến `ECOMMERCE_PG_DSN`.
Cổng 8000 đã dùng cho API gợi ý của project nên UI này dùng 8088.
