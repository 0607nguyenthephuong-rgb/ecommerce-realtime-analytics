"""Publish a pgvector neighbor index and an immutable replay snapshot.

The active set is driven by catalog availability, never by popularity alone.
"""
import argparse
import hashlib
import json
from pathlib import Path

from recommendation.config import postgres_dsn


def sync_lifecycle(cursor):
    # A new catalog row stays searchable, including cold-start items. Products
    # explicitly unavailable in the serving catalog are retained but excluded.
    cursor.execute("""UPDATE reco_product_embedding e SET
      is_searchable=false, lifecycle_state='inactive', updated_at=now()
      FROM reco_product p WHERE p.product_id=e.product_id AND (NOT p.observed_active OR NOT e.catalog_available)
        AND e.is_searchable""")
    cursor.execute("""UPDATE reco_product_embedding e SET
      is_searchable=true, lifecycle_state='active', updated_at=now()
      FROM reco_product p WHERE p.product_id=e.product_id AND p.observed_active AND e.catalog_available
        AND (NOT e.is_searchable OR e.lifecycle_state<>'active')""")


def build(args):
    import psycopg

    if args.neighbors < 1 or args.neighbors > 200:
        raise ValueError("neighbors must be between 1 and 200")
    snapshot_base = Path(args.snapshot)
    snapshot_base.parent.mkdir(parents=True, exist_ok=True)
    with psycopg.connect(args.postgres_dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(hashtext('reco_semantic_publish'))")
            sync_lifecycle(cursor)
            column = "raw_embedding" if args.mode == "raw" else "enriched_embedding"
            cursor.execute(f"""SELECT product_id,source_hash FROM reco_product_embedding
                WHERE is_searchable AND {column} IS NOT NULL ORDER BY product_id""")
            products = cursor.fetchall()
            if not products:
                raise ValueError(f"no searchable products with {args.mode} embeddings")
            identity = json.dumps({"mode": args.mode, "neighbors": args.neighbors,
                                   "products": products}, default=str)
            version = hashlib.sha256(identity.encode()).hexdigest()[:16]
            snapshot = snapshot_base.with_name(
                f"{snapshot_base.stem}-{version}{snapshot_base.suffix}")
            cursor.execute("SELECT version FROM reco_semantic_control WHERE id=1")
            published = cursor.fetchone()
            if published and published[0] == version and snapshot.is_file():
                print(json.dumps({"version": version, "mode": args.mode,
                                  "products": len(products), "snapshot": str(snapshot),
                                  "unchanged": True}))
                return
            cursor.execute("DELETE FROM reco_semantic_neighbors WHERE index_version=%s", (version,))
            rows = []
            for source_item, _ in products:
                # The partial HNSW index handles the expensive nearest-neighbor
                # lookup here; online requests only read the published rows.
                cursor.execute(f"""SELECT target.product_id,
                       1 - (target.{column} <=>
                         (SELECT seed.{column} FROM reco_product_embedding seed WHERE seed.product_id=%s)) AS similarity
                    FROM reco_product_embedding target
                    WHERE target.product_id<>%s AND target.is_searchable
                      AND target.{column} IS NOT NULL
                    ORDER BY target.{column} <=>
                      (SELECT seed.{column} FROM reco_product_embedding seed WHERE seed.product_id=%s)
                    LIMIT %s""", (source_item, source_item, source_item, args.neighbors))
                for rank, (target_item, similarity) in enumerate(cursor.fetchall(), 1):
                    if similarity > 0:
                        rows.append((version, source_item, target_item, float(similarity), rank))
                if len(rows) >= 10000:
                    cursor.executemany("""INSERT INTO reco_semantic_neighbors
                        (index_version,source_item,target_item,similarity,rank)
                        VALUES (%s,%s,%s,%s,%s)""", rows)
                    rows.clear()
            if rows:
                cursor.executemany("""INSERT INTO reco_semantic_neighbors
                    (index_version,source_item,target_item,similarity,rank)
                    VALUES (%s,%s,%s,%s,%s)""", rows)
            cursor.execute("""INSERT INTO reco_semantic_control(id,version,mode)
                VALUES (1,%s,%s) ON CONFLICT (id) DO UPDATE SET
                version=EXCLUDED.version,mode=EXCLUDED.mode,published_at=now()""",
                (version, args.mode))
            cursor.execute("""SELECT source_item,target_item,similarity
                FROM reco_semantic_neighbors WHERE index_version=%s
                ORDER BY source_item,rank""", (version,))
            partial = snapshot.with_suffix(snapshot.suffix + ".partial")
            with partial.open("w", encoding="utf-8") as handle:
                for seed, target, similarity in cursor:
                    handle.write(json.dumps({"source_item": seed, "target_item": target,
                                             "similarity": similarity}) + "\n")
        connection.commit()
    partial.replace(snapshot)
    print(json.dumps({"version": version, "mode": args.mode,
                      "products": len(products), "snapshot": str(snapshot)}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-dsn", default=postgres_dsn())
    parser.add_argument("--mode", choices=("raw", "enriched"), default="raw")
    parser.add_argument("--neighbors", type=int, default=40)
    parser.add_argument("--snapshot", required=True)
    build(parser.parse_args())


if __name__ == "__main__":
    main()
