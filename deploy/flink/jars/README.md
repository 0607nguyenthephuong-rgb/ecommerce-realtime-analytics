# Flink connector JARs

`docker-compose.flink.yml` mount **từng file** trong thư mục này vào
`/opt/flink/lib/`. Không mount cả thư mục, vì sẽ che mất JAR mặc định của image.

| File (tên mount cố định) | Vai trò |
| --- | --- |
| `flink-sql-connector-kafka-3.3.0-1.20.jar` | Kafka source cho Flink 1.20 |
| `flink-connector-jdbc-3.4.0-1.20.jar` | JDBC sink (upsert Postgres) |
| `postgresql-42.7.4.jar` | driver PostgreSQL |

Tải bằng:

```bash
bash scripts/fetch_jars.sh
CHECK_IMAGE=1 bash scripts/fetch_jars.sh   # kèm kiểm tra flink-json trong image
```

Lưu ý:

- Nếu file **không tồn tại**, Docker sẽ tạo **thư mục rỗng** cùng tên và
  `/opt/flink/lib` bị che ⇒ job lỗi `ClassNotFoundException`. Luôn chạy
  `fetch_jars.sh` trước `docker compose up`.
- `format = json` cần `flink-json`; image `flink:1.20.3-scala_2.12-java17` thường đã có sẵn
  (kiểm tra bằng `CHECK_IMAGE=1`).
- Các JAR trong thư mục này bị `.gitignore` chặn (không commit binary).
