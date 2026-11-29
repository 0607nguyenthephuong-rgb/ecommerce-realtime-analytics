#!/usr/bin/env bash
# Download the Flink connectors used by the fast path.
# Mount points in deploy/flink/docker-compose.flink.yml use these exact names.
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JARS="$ROOT/deploy/flink/jars"
MAVEN="https://repo.maven.apache.org/maven2"
mkdir -p "$JARS"

check_zip() {
    python - "$1" <<'PY'
import sys, zipfile
path = sys.argv[1]
with zipfile.ZipFile(path) as archive:
    bad = archive.testzip()
if bad is not None:
    raise SystemExit(f"corrupt entry: {bad}")
PY
}

fetch() {
    local name="$1" url="$2"
    if [[ -s "$JARS/$name" ]]; then
        printf 'skip   %-45s %10s bytes\n' "$name" "$(stat -c%s "$JARS/$name")"
        return 0
    fi
    printf 'fetch  %-45s ' "$name"
    if ! curl -fsSL --retry 3 --connect-timeout 20 --max-time 300 \
            -o "$JARS/$name.part" "$url"; then
        rm -f "$JARS/$name.part"
        printf 'FAILED\n  url: %s\n' "$url"
        return 1
    fi
    if ! check_zip "$JARS/$name.part"; then
        rm -f "$JARS/$name.part"
        printf 'FAILED (not a valid jar)\n  url: %s\n' "$url"
        return 1
    fi
    mv "$JARS/$name.part" "$JARS/$name"
    printf '%10s bytes\n' "$(stat -c%s "$JARS/$name")"
}

fetch "flink-sql-connector-kafka-3.3.0-1.20.jar" \
    "$MAVEN/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar" \
    || { echo "Hint: try another Flink 1.20 build (3.4.0-1.20) and update the mount name"; exit 1; }
fetch "flink-connector-jdbc-3.4.0-1.20.jar" \
    "$MAVEN/org/apache/flink/flink-connector-jdbc/3.4.0-1.20/flink-connector-jdbc-3.4.0-1.20.jar" \
    || { echo "Hint: try 3.3.0-1.20 and update the mount name"; exit 1; }
fetch "postgresql-42.7.4.jar" \
    "$MAVEN/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar" \
    || exit 1

echo
echo "JARs in $JARS"
ls -l "$JARS"/*.jar

if [[ "${CHECK_IMAGE:-0}" == "1" ]]; then
    echo
    echo "flink-json inside flink:1.20.3-scala_2.12-java17 (needed by format=json):"
    docker run --rm flink:1.20.3-scala_2.12-java17 sh -lc \
        'ls /opt/flink/lib | grep -i json || echo "MISSING flink-json"'
fi
