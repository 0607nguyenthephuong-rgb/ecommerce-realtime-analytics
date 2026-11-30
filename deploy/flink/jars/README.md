# Flink connector JARs

`docker-compose.flink.yml` mounts **individual files** from this directory into
`/opt/flink/lib/`. Never mount the whole directory: that would hide the JARs that
ship with the image.

| File (mount name is fixed) | Purpose |
| --- | --- |
| `flink-sql-connector-kafka-3.3.0-1.20.jar` | Kafka source for Flink 1.20 |
| `flink-connector-jdbc-3.4.0-1.20.jar` | JDBC sink (Postgres upsert) |
| `postgresql-42.7.4.jar` | PostgreSQL driver |

Download them with:

```bash
bash scripts/fetch_jars.sh
CHECK_IMAGE=1 bash scripts/fetch_jars.sh   # also checks for flink-json in the image
```

Notes:

- If a file is **missing**, Docker creates an **empty directory** with that name and
  shadows `/opt/flink/lib`, so the job fails with `ClassNotFoundException`. Always run
  `fetch_jars.sh` before `docker compose up`.
- `format = json` needs `flink-json`; the `flink:1.20.3-scala_2.12-java17` image already
  ships it (verify with `CHECK_IMAGE=1`).
- These JARs are git-ignored and are never committed.
