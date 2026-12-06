#!/usr/bin/env bash
# Fast reset of this project's Oracle tables using TRUNCATE.
#
# scripts/reset_oracle.sh deletes row by row, which is fine for small tables but
# takes minutes (and a large rollback segment) once payment_outbox holds
# millions of rows. TRUNCATE is O(1) and keeps the schema in place.
set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

# Same process pattern as scripts/reset_oracle.sh; keep the two in sync.
running="$(pgrep -af 'producer[.]oracle_producer|producer[.]producer|producer/(oracle_)?producer[.]py|streaming/(bronze|silver|gold)_ingestion[.]py' || true)"
if [[ -n "$running" ]]; then
    echo "ERROR: stop the producer and pipeline before resetting Oracle:" >&2
    echo "$running" >&2
    exit 1
fi

# Oracle refuses TRUNCATE on a table referenced by an enabled foreign key
# (ORA-02266), even when the child table is empty, and TRUNCATE ... CASCADE only
# follows ON DELETE CASCADE keys, which these tables do not use. So the payment
# foreign keys are disabled, the tables truncated, and the keys enabled again
# (also when something fails half way). Any SQL error stops the script with a
# non-zero exit code.
docker exec -i ecommerce-oracle sqlplus -S \
    "ecommerce/${ORACLE_APP_PASSWORD:-EcommerceDev123}@//localhost:1521/FREEPDB1" <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
WHENEVER OSERROR EXIT FAILURE
SET HEADING OFF
SET FEEDBACK OFF
SET SERVEROUTPUT ON
DECLARE
    TYPE name_list IS TABLE OF VARCHAR2(128);
    tables CONSTANT name_list := name_list(
        'PAYMENT_OUTBOX', 'PAYMENT_TRANSACTIONS', 'PAYMENT_ORDERS',
        'PAYMENT_CATALOG', 'PAYMENT_INGESTED_EVENTS');

    PROCEDURE set_foreign_keys(action VARCHAR2) IS
    BEGIN
        FOR fk IN (SELECT table_name, constraint_name FROM user_constraints
                    WHERE constraint_type = 'R' AND table_name LIKE 'PAYMENT\_%' ESCAPE '\') LOOP
            EXECUTE IMMEDIATE 'ALTER TABLE ' || fk.table_name || ' ' || action
                              || ' CONSTRAINT ' || fk.constraint_name;
        END LOOP;
    END;
BEGIN
    set_foreign_keys('DISABLE');
    BEGIN
        FOR i IN 1 .. tables.COUNT LOOP
            EXECUTE IMMEDIATE 'TRUNCATE TABLE ' || tables(i);
        END LOOP;
    EXCEPTION WHEN OTHERS THEN
        set_foreign_keys('ENABLE');
        RAISE;
    END;
    set_foreign_keys('ENABLE');
END;
/
SELECT 'ingested=' || COUNT(*) FROM payment_ingested_events;
SELECT 'outbox=' || COUNT(*) FROM payment_outbox;
EXIT
SQL
