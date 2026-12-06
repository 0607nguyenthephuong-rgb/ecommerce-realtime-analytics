from recommendation import demo_routes


def test_top_orders_and_rounds():
    result = demo_routes._top({"a": 0.1, "b": 0.5, "c": 0.3}, 2)
    assert [item["key"] for item in result] == ["b", "c"]
    assert demo_routes._top(None) == []
