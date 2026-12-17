"""Semantic retrieval uses the same candidate fusion as other sources."""
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

from recommendation.features import build_features
from recommendation.retrieval import generate_candidates
from recommendation.semantic.enrich import (embed_batch, prepare_batch, source_hash,
                                             source_text, vector_literal)
from recommendation.stores.replay import ReplayStore


def test_source_hash_changes_with_metadata_but_not_availability():
    row = {"title": "Blue shirt", "available": "true"}
    assert "Blue shirt" in source_text(row)
    assert source_hash(row, "model", "llm") == source_hash({**row, "available": "false"}, "model", "llm")
    assert source_hash(row, "model", "llm") != source_hash({**row, "title": "Red shirt"}, "model", "llm")


def test_embedding_dimension_is_checked():
    try:
        vector_literal([0.1] * 3)
    except ValueError as exc:
        assert "384" in str(exc)
    else:
        raise AssertionError("wrong vector dimension accepted")


def test_semantic_score_is_normalized_and_weights_recent_seed_more():
    from recommendation.candidate_policy import semantic_scores

    neighbors = {10: [(30, 0.6)], 20: [(30, 1.0)]}
    score = semantic_scores([10, 20], lambda seed: neighbors[seed])[30]
    assert round(score, 6) == round((1.0 + 0.6 / 2) / 1.5, 6)
    assert 0 <= score <= 1


def test_semantic_source_and_feature_use_snapshot_scores():
    from recommendation.contracts import Event

    cutoff = datetime(2020, 1, 2, tzinfo=timezone.utc)
    event = Event("e1", datetime(2020, 1, 1, tzinfo=timezone.utc), "view", 1, 10)
    other = Event("e2", datetime(2020, 1, 1, tzinfo=timezone.utc), "view", 2, 20)
    config = {"product": {"catalog_active_lookback_days": 90},
              "covisitation": {"context_items": 10, "half_life_days": 7,
                                "history_days": 14, "min_pair_sessions": 1,
                                "neighbor_top_k": 50}}
    store = ReplayStore([event, other], [], cutoff, config,
                        neighbor_index={}, semantic_index={10: [(20, 0.8)]})
    context = {"cutoff": cutoff, "recent_items": [10], "session": {}, "profile": {}}
    policy = {"limit": 10, "covisitation_budget": 1, "category_budget": 1,
              "brand_budget": 1, "repeat_budget": 1, "trending_budget": 1,
              "semantic_budget": 1, "semantic_enabled": True}
    candidates = generate_candidates(context, store, policy)
    semantic = next(row for row in candidates if row.product_id == 20)
    assert "semantic" in semantic.sources
    from recommendation.feature_schema import FEATURES
    vector = build_features(context, [semantic], store)[0]
    assert vector[FEATURES.index("retrieval_semantic")] == 1.0
    assert vector[FEATURES.index("semantic_similarity")] == 0.8


def test_parallel_enrichment_keeps_catalog_product_mapping(monkeypatch):
    import time
    from recommendation.semantic import enrich

    def fake_llm(row, args):
        if row["title"] == "first":
            time.sleep(0.03)
        return row["title"], {"title": row["title"]}

    monkeypatch.setattr(enrich, "enrich_with_retry", fake_llm)
    args = SimpleNamespace(vllm_model="model")
    rows = [(1, {"title": "first"}, "hash1", True),
            (2, {"title": "second"}, "hash2", True)]
    with ThreadPoolExecutor(max_workers=2) as executor:
        prepared, failures = prepare_batch(rows, args, executor)
    assert failures == 0
    assert [(row[0], row[5]) for row in prepared] == [(1, "first"), (2, "second")]


def test_embeddings_are_encoded_in_two_batches():
    class Encoder:
        def __init__(self):
            self.calls = []

        def encode(self, texts, **kwargs):
            self.calls.append(list(texts))
            return [[0.01] * 384 for _ in texts]

    prepared = [(1, {"title": "first"}, "hash1", True, "title: first", "first", {}),
                (2, {"title": "second"}, "hash2", True, "title: second", None, {})]
    encoder = Encoder()
    payload = embed_batch(prepared, encoder, 64, "llm", "encoder")
    assert [len(call) for call in encoder.calls] == [2, 1]
    assert [row[0] for row in payload] == [1, 2]
    assert payload[0][9] is not None and payload[1][9] is None


def test_retry_only_transient_vllm_errors(monkeypatch):
    from urllib.error import HTTPError
    from recommendation.semantic import enrich

    calls = []

    def temporary_failure(*args):
        calls.append(1)
        if len(calls) == 1:
            raise HTTPError("http://localhost", 503, "unavailable", {}, None)
        return "description", {}

    monkeypatch.setattr(enrich, "enrich_with_vllm", temporary_failure)
    monkeypatch.setattr(enrich.time, "sleep", lambda delay: None)
    args = SimpleNamespace(vllm_url="http://localhost", vllm_model="model",
                           vllm_max_tokens=256, vllm_timeout=5,
                           vllm_max_input_chars=4000, vllm_retries=2)
    assert enrich.enrich_with_retry({"title": "item"}, args)[0] == "description"
    assert len(calls) == 2


def test_catalog_batches_obey_row_limit_even_with_multiline_csv():
    import csv
    import io
    from recommendation.semantic.enrich import catalog_batches

    reader = csv.DictReader(io.StringIO('product_id,description\n1,"first\nline"\n2,second\n3,third\n'))
    batches = list(catalog_batches(reader, size=2, limit=2))
    assert [[row["product_id"] for row in batch] for batch in batches] == [["1", "2"]]


def test_default_vision_model_and_server_model_check(monkeypatch):
    import io
    import json
    import pytest
    from recommendation.semantic import enrich

    assert enrich.DEFAULT_VLM_MODEL == "HuggingFaceTB/SmolVLM-500M-Instruct"
    urls = []

    def fake_open(url, timeout):
        urls.append(url)
        return io.BytesIO(json.dumps({"data": [{"id": enrich.DEFAULT_VLM_MODEL}]}).encode())

    monkeypatch.setattr(enrich, "urlopen", fake_open)
    args = SimpleNamespace(vllm_model=enrich.DEFAULT_VLM_MODEL,
                           vllm_url="http://localhost:8001/v1")
    enrich.ensure_vllm_ready(args)
    assert urls == ["http://localhost:8001/v1/models"]
    args.vllm_model = "wrong-model"
    with pytest.raises(RuntimeError, match="does not serve"):
        enrich.ensure_vllm_ready(args)
