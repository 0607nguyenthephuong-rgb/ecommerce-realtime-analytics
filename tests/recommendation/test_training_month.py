import importlib.util
import json
from pathlib import Path

from producer.producer import discover_csv_files


SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "prepare_training_month.py"
SPEC = importlib.util.spec_from_file_location("prepare_training_month", SCRIPT)
training_month = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(training_month)


HEADER = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session,quantity\n"


def write_csv(path, rows):
    path.write_text(HEADER + "\n".join(rows) + "\n")


def test_earliest_month_becomes_canonical_offline_training_data(tmp_path):
    write_csv(tmp_path / "later.csv", "2019-11-01 00:00:00 UTC,view,2,2,later,B,3.00,2,s2,".splitlines())
    write_csv(tmp_path / "first.csv", [
        "2019-10-01 00:00:00 UTC,view,1,1,first,A,2.00,1,s1,",
        "2019-10-02 00:00:00 UTC,purchase,1,1,first,A,2.00,1,s1,1",
        "2019-10-03 00:00:00 UTC,view,3,1,first,A,4.00,1,s3,",
    ])
    selected = training_month.source_file(tmp_path, None)
    assert selected.name == "first.csv"
    output = tmp_path / "training.jsonl"
    manifest = training_month.create_dataset(selected, output, 100)
    rows = [json.loads(line) for line in output.read_text().splitlines()]
    assert len(rows) == 3
    assert rows[0]["category_key"] == "1"  # category_id wins over category_code ("first")
    assert rows[1]["observed_unit_price"] == "2.00"
    assert manifest["replay_to"] < manifest["observed_until"]


def test_stream_file_exclusion_uses_relative_name(tmp_path):
    write_csv(tmp_path / "2019-Oct.csv", "2019-10-01 00:00:00 UTC,view,1,1,c,B,1,1,s,".splitlines())
    write_csv(tmp_path / "2019-Nov.csv", "2019-11-01 00:00:00 UTC,view,2,1,c,B,1,2,s,".splitlines())
    result = discover_csv_files(tmp_path, "*.csv", ["2019-Oct.csv"])
    assert [path.name for path in result] == ["2019-Nov.csv"]
