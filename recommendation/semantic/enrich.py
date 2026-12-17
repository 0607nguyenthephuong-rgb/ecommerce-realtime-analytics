"""Enrich a real product catalog and store both raw and LLM text embeddings.

CSV columns: product_id,title,description,specifications,image_url,category,brand,available.
Only product_id and one of title/description/specifications/image_url are required.
No Pandas or generative model is used by the online recommendation path.
"""
import argparse
import csv
import hashlib
import json
import os
import random
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from recommendation.config import postgres_dsn


ENRICHMENT_VERSION = "catalog-grounded-v2"
DEFAULT_VLM_MODEL = "HuggingFaceTB/SmolVLM-500M-Instruct"


def source_text(row):
    parts = [f"{key}: {row[key].strip()}" for key in
             ("title", "description", "specifications", "category", "brand")
             if row.get(key) and row[key].strip()]
    return "\n".join(parts)


def source_hash(row, embedding_model, enrichment_model):
    payload = {key: (row.get(key) or "").strip() for key in
               ("title", "description", "specifications", "image_url", "category", "brand")}
    payload.update(embedding_model=embedding_model, enrichment_model=enrichment_model)
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def vector_literal(values):
    if len(values) != 384:
        raise ValueError(f"expected a 384-dimensional embedding, received {len(values)}")
    return "[" + ",".join(str(float(value)) for value in values) + "]"


def enrich_with_vllm(row, endpoint, model, max_tokens=256, timeout=120,
                     max_input_chars=4000):
    text = source_text(row)[:max_input_chars]
    image_url = (row.get("image_url") or "").strip()
    if not text and not image_url:
        raise ValueError("product has no metadata or image")
    user_content = [{"type": "text", "text": "Catalog evidence:\n" + text}]
    if image_url:
        user_content.append({"type": "image_url", "image_url": {"url": image_url}})
    schema = {"type": "object", "properties": {
        "description": {"type": "string"},
        "attributes": {"type": "object", "additionalProperties": {"type": "string"}}},
        "required": ["description", "attributes"], "additionalProperties": False}
    request = Request(endpoint.rstrip("/") + "/chat/completions", data=json.dumps({
        "model": model,
        "messages": [
            {"role": "system", "content": "Describe this product concisely using only the supplied catalog text and visible image evidence. Extract only supported attributes. Never invent material, color, size, or use case. Return JSON."},
            {"role": "user", "content": user_content}],
        "temperature": 0,
        "max_tokens": max_tokens,
        "response_format": {"type": "json_schema", "json_schema": {"name": "product_enrichment", "schema": schema}}
    }).encode(), headers={"Content-Type": "application/json"})
    with urlopen(request, timeout=timeout) as response:
        answer = json.load(response)
    output = json.loads(answer["choices"][0]["message"]["content"])
    if not isinstance(output, dict) or not isinstance(output.get("description"), str) or \
            not isinstance(output.get("attributes"), dict):
        raise ValueError("invalid vLLM enrichment response")
    attributes = output["attributes"]
    if any(not isinstance(key, str) or not isinstance(value, str) for key, value in attributes.items()):
        raise ValueError("invalid attribute value")
    # Text-only fields must be traceable to source data. Image attributes are
    # kept separate because a text assertion cannot validate visual evidence.
    if not image_url and any(value.casefold() not in text.casefold() for value in attributes.values()):
        raise ValueError("vLLM returned an attribute unsupported by source text")
    description = output["description"].strip()
    if not description or len(description) > 1000:
        raise ValueError("empty or oversized generated description")
    if not image_url:
        # Conservative text-grounding check. Paraphrases that introduce new
        # descriptive terms are rejected; the operator can improve source text.
        common = {"with", "this", "that", "from", "product", "item", "and", "for",
                  "the", "its", "has", "are", "use", "made", "designed"}
        evidence = set(re.findall(r"[a-z0-9]+", text.casefold()))
        claims = set(re.findall(r"[a-z0-9]+", description.casefold()))
        unsupported = {word for word in claims if len(word) > 3 and word not in common and word not in evidence}
        if unsupported:
            raise ValueError(f"description contains unsupported terms: {sorted(unsupported)[:5]}")
    return description, attributes


def enrich_with_retry(row, args):
    for attempt in range(args.vllm_retries + 1):
        try:
            return enrich_with_vllm(row, args.vllm_url, args.vllm_model,
                                    args.vllm_max_tokens, args.vllm_timeout,
                                    args.vllm_max_input_chars)
        except HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or attempt == args.vllm_retries:
                raise
        except (URLError, TimeoutError, ConnectionError) as exc:
            if attempt == args.vllm_retries:
                raise
        time.sleep(min(2 ** attempt, 8) + random.uniform(0, 0.25))


def ensure_vllm_ready(args):
    """Fail before a catalog batch if the vision model is not being served."""
    if not args.vllm_model:
        return
    with urlopen(args.vllm_url.rstrip("/") + "/models", timeout=5) as response:
        models = json.load(response)
    available = {row.get("id") for row in models.get("data", ())}
    if args.vllm_model not in available:
        raise RuntimeError(f"vLLM at {args.vllm_url} does not serve {args.vllm_model}; "
                           f"available models: {sorted(str(item) for item in available)}")


def catalog_batches(reader, size, limit):
    batch = []
    for index, row in enumerate(reader, 1):
        if limit and index > limit:
            break
        batch.append(row)
        if len(batch) == size:
            yield batch
            batch = []
    if batch:
        yield batch


def prepare_batch(changed_rows, args, executor):
    """Bounded parallel vLLM requests; results stay in catalog order."""
    results = {}
    failures = 0
    if args.vllm_model:
        futures = {executor.submit(enrich_with_retry, row, args): product_id
                   for product_id, row, _, _ in changed_rows}
        for future in as_completed(futures):
            product_id = futures[future]
            try:
                results[product_id] = future.result()
            except Exception as exc:
                failures += 1
                print(f"product {product_id}: enrichment failed: {exc}", file=sys.stderr, flush=True)
    prepared = []
    for product_id, row, digest, available in changed_rows:
        if args.vllm_model and product_id not in results:
            continue
        raw = source_text(row)
        description, extracted = results.get(product_id, (None, {}))
        if not raw:
            raw = description or ""
        if not raw:
            failures += 1
            print(f"product {product_id}: no text to embed", file=sys.stderr, flush=True)
            continue
        attributes = {key: row[key].strip() for key in ("category", "brand") if row.get(key)}
        attributes.update(extracted)
        prepared.append((product_id, row, digest, available, raw, description, attributes))
    return prepared, failures


def embed_batch(prepared, encoder, batch_size, enrichment_model, embedding_model):
    """Two batched encode calls at most, regardless of the number of products."""
    if not prepared:
        return []
    raw_vectors = encoder.encode([item[4] for item in prepared], batch_size=batch_size,
                                 normalize_embeddings=True, show_progress_bar=False)
    enriched_positions = [i for i, item in enumerate(prepared) if item[5]]
    enriched_vectors = {}
    if enriched_positions:
        texts = [prepared[i][4] + "\n" + prepared[i][5] for i in enriched_positions]
        encoded = encoder.encode(texts, batch_size=batch_size, normalize_embeddings=True,
                                 show_progress_bar=False)
        enriched_vectors = {i: vector_literal(vector)
                            for i, vector in zip(enriched_positions, encoded)}
    return [(product_id, digest, embedding_model, enrichment_model,
             row.get("title"), row.get("description"), description,
             json.dumps(attributes), vector_literal(raw_vectors[i]),
             enriched_vectors.get(i), available, available, available)
            for i, (product_id, row, digest, available, _, description, attributes)
            in enumerate(prepared)]


UPSERT = """INSERT INTO reco_product_embedding
    (product_id,source_hash,embedding_model,enrichment_model,title,source_description,
     generated_description,attributes,raw_embedding,enriched_embedding,
     catalog_available,lifecycle_state,is_searchable)
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s::jsonb,%s::vector,%s::vector,%s,
            CASE WHEN %s THEN 'new' ELSE 'inactive' END,%s)
    ON CONFLICT (product_id) DO UPDATE SET
      source_hash=EXCLUDED.source_hash, embedding_model=EXCLUDED.embedding_model,
      enrichment_model=EXCLUDED.enrichment_model, title=EXCLUDED.title,
      source_description=EXCLUDED.source_description,
      generated_description=EXCLUDED.generated_description,
      attributes=EXCLUDED.attributes, raw_embedding=EXCLUDED.raw_embedding,
      enriched_embedding=EXCLUDED.enriched_embedding,
      catalog_available=EXCLUDED.catalog_available,
      lifecycle_state=CASE WHEN EXCLUDED.catalog_available THEN 'new' ELSE 'inactive' END,
      is_searchable=EXCLUDED.catalog_available, updated_at=now()"""


def run(args):
    import psycopg
    if not 1 <= args.batch_size <= 1024:
        raise ValueError("batch-size must be between 1 and 1024")
    if not 1 <= args.vllm_concurrency <= args.batch_size:
        raise ValueError("vllm-concurrency must be between 1 and batch-size")
    if (args.vllm_retries < 0 or args.vllm_max_tokens < 32 or
            args.vllm_timeout <= 0 or args.vllm_max_input_chars < 100):
        raise ValueError("invalid vLLM retry, token, or timeout setting")
    seen = changed = skipped = failed = 0
    started = time.monotonic()
    encoder = None
    checked_vllm = False
    with psycopg.connect(args.postgres_dsn) as connection, \
            open(args.catalog, newline="", encoding="utf-8-sig") as handle, \
            ThreadPoolExecutor(max_workers=args.vllm_concurrency) as executor:
        reader = csv.DictReader(handle)
        if not reader.fieldnames or "product_id" not in reader.fieldnames:
            raise ValueError("catalog CSV must contain product_id")
        with connection.cursor() as cursor:
            for batch in catalog_batches(reader, args.batch_size, args.limit):
                seen += len(batch)
                ids = [int(row["product_id"]) for row in batch]
                if len(ids) != len(set(ids)):
                    raise ValueError("duplicate product_id within catalog batch")
                cursor.execute("""SELECT product_id, source_hash, catalog_available
                    FROM reco_product_embedding WHERE product_id=ANY(%s)""", (ids,))
                existing = {int(item): (digest, available) for item, digest, available in cursor.fetchall()}
                changed_rows = []
                availability_updates = []
                for product_id, row in zip(ids, batch):
                    value = (row.get("available") or "true").strip().lower()
                    if value not in ("true", "false", "1", "0"):
                        raise ValueError(f"product {product_id}: available must be true or false")
                    available = value in ("true", "1")
                    enrichment_identity = (f"{ENRICHMENT_VERSION}|{args.vllm_model}|tokens={args.vllm_max_tokens}"
                                           f"|chars={args.vllm_max_input_chars}") if args.vllm_model else ""
                    digest = source_hash(row, args.embedding_model, enrichment_identity)
                    prior = existing.get(product_id)
                    if prior and prior[0] == digest:
                        skipped += 1
                        if prior[1] != available:
                            availability_updates.append((available, available, available, product_id))
                        continue
                    if not source_text(row) and not (row.get("image_url") or "").strip():
                        failed += 1
                        print(f"product {product_id}: no catalog evidence", file=sys.stderr, flush=True)
                        continue
                    changed_rows.append((product_id, row, digest, available))
                if changed_rows and args.vllm_model and not checked_vllm:
                    ensure_vllm_ready(args)
                    checked_vllm = True
                vllm_started = time.monotonic()
                prepared, errors = prepare_batch(changed_rows, args, executor)
                vllm_seconds = time.monotonic() - vllm_started
                failed += errors
                embedding_started = time.monotonic()
                if prepared and encoder is None:
                    from sentence_transformers import SentenceTransformer

                    encoder_device = args.embedding_device or ("cpu" if args.vllm_model else None)
                    encoder = SentenceTransformer(args.embedding_model, **({"device": encoder_device}
                                                                           if encoder_device else {}))
                    if encoder.get_sentence_embedding_dimension() != 384:
                        raise ValueError("the semantic SQL schema requires a 384-dimensional model")
                payload = embed_batch(prepared, encoder, args.batch_size,
                                      args.vllm_model, args.embedding_model)
                embedding_seconds = time.monotonic() - embedding_started
                if availability_updates:
                    cursor.executemany("""UPDATE reco_product_embedding SET catalog_available=%s,
                        is_searchable=%s,
                        lifecycle_state=CASE WHEN %s THEN 'active' ELSE 'inactive' END,
                        updated_at=now() WHERE product_id=%s""", availability_updates)
                if payload:
                    cursor.executemany(UPSERT, payload)
                    changed += len(payload)
                connection.commit()
                elapsed = max(time.monotonic() - started, 0.001)
                print(json.dumps({"seen": seen, "upserted": changed, "unchanged": skipped,
                                  "errors": failed,
                                  "products_per_second": round(seen / elapsed, 2),
                                  "upserts_per_second": round(changed / elapsed, 2),
                                  "batch_vllm_seconds": round(vllm_seconds, 2),
                                  "batch_embedding_seconds": round(embedding_seconds, 2)}),
                      file=sys.stderr, flush=True)
    print(json.dumps({"seen": seen, "upserted": changed, "unchanged": skipped,
                      "enrichment_errors": failed,
                      "seconds": round(time.monotonic() - started, 2)}))
    if failed:
        raise RuntimeError(f"{failed} catalog products failed; rerun to retry only unfinished products")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--postgres-dsn", default=postgres_dsn())
    parser.add_argument("--embedding-model", default="sentence-transformers/all-MiniLM-L6-v2")
    parser.add_argument("--embedding-device", default=None)
    parser.add_argument("--vllm-url", default=os.environ.get("RECO_VLLM_URL", "http://localhost:8001/v1"))
    parser.add_argument("--vllm-model", default=os.environ.get("RECO_VLLM_MODEL", DEFAULT_VLM_MODEL))
    parser.add_argument("--limit", type=int, default=0)
    parser.add_argument("--batch-size", type=int, default=64)
    parser.add_argument("--vllm-concurrency", type=int, default=4)
    parser.add_argument("--vllm-retries", type=int, default=3)
    parser.add_argument("--vllm-max-tokens", type=int, default=256)
    parser.add_argument("--vllm-max-input-chars", type=int, default=4000)
    parser.add_argument("--vllm-timeout", type=float, default=120)
    run(parser.parse_args())


if __name__ == "__main__":
    main()
