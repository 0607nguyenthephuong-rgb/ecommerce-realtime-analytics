import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("render_flink_sql", ROOT / "scripts" / "render_flink_sql.py")
renderer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(renderer)

SQL_FILES = sorted((ROOT / "deploy" / "flink" / "sql").glob("*.sql"))


def test_defaults_leave_the_sql_unchanged():
    for path in SQL_FILES:
        text = path.read_text()
        assert renderer.render(text, {}) == text


def test_settings_are_filled_in_everywhere():
    environ = {"ECOMMERCE_TOPIC": "my.events", "ECOMMERCE_PAYMENTS_TOPIC": "my.payments",
               "ECOMMERCE_POSTGRES_PASSWORD": "pa'ss/w&rd"}
    for path in SQL_FILES:
        out = renderer.render(path.read_text(), environ)
        assert "ecommerce_dev_password" not in out
        assert "'topic' = 'ecommerce.events.replay'" not in out
        assert "'topic' = 'ecommerce.payments'" not in out
    metrics = renderer.render((ROOT / "deploy/flink/sql/rt_payment_metrics.sql").read_text(), environ)
    assert "'topic' = 'my.events'" in metrics and "'topic' = 'my.payments'" in metrics
    assert "'password' = 'pa''ss/w&rd'" in metrics  # quote doubled for SQL


def test_alerts_topic_is_not_renamed():
    out = renderer.render((ROOT / "deploy/flink/sql/fraud_cep.sql").read_text(),
                          {"ECOMMERCE_TOPIC": "x", "ECOMMERCE_PAYMENTS_TOPIC": "y"})
    assert "'topic' = 'ecommerce.alerts'" in out
