#!/usr/bin/env python3
"""Print a Flink SQL file with the project's settings filled in.

The files in deploy/flink/sql hold the development defaults (topic names and
the PostgreSQL password). scripts/flink_submit.sh pipes them through this
renderer so that ECOMMERCE_TOPIC, ECOMMERCE_PAYMENTS_TOPIC and
ECOMMERCE_POSTGRES_PASSWORD reach Flink as well. With none of them set the
output equals the input.
"""
import os
import sys
from pathlib import Path

DEFAULTS = {
    "'topic' = 'ecommerce.events.replay'": ("ECOMMERCE_TOPIC", "'topic' = '{}'"),
    "'topic' = 'ecommerce.payments'": ("ECOMMERCE_PAYMENTS_TOPIC", "'topic' = '{}'"),
    "'password' = 'ecommerce_dev_password'": ("ECOMMERCE_POSTGRES_PASSWORD", "'password' = '{}'"),
}


def sql_literal(value):
    return value.replace("'", "''")


def render(text, environ=os.environ):
    for default, (variable, template) in DEFAULTS.items():
        value = environ.get(variable)
        if value:
            text = text.replace(default, template.format(sql_literal(value)))
    return text


def main(argv):
    if len(argv) != 2:
        print("usage: render_flink_sql.py FILE.sql", file=sys.stderr)
        return 2
    sys.stdout.write(render(Path(argv[1]).read_text(encoding="utf-8")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
