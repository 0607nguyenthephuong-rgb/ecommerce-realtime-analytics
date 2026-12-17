"""Snapshot-consistent PostgreSQL adapter for shared retrieval and features."""
from collections import defaultdict
import os
from pathlib import Path

from .. import candidate_policy as policy


class PostgresStore:
    def __init__(self, connection, bundle, index_version, stream_epoch=1):
        self.connection = connection
        self.bundle = bundle
        self.index_version = index_version
        self.stream_epoch = stream_epoch
        self._products = {}

    def candidates(self, source, context, limit):
        with self.connection.cursor() as cursor:
            if source == "covisitation":
                seeds = list(context.get("recent_items", ())[-policy.SEED_ITEMS:])
                if not seeds or not self.index_version:
                    return []
                cursor.execute("""
                    SELECT source_item, target_item, score FROM reco_item_neighbors
                    WHERE index_version = %s AND source_item = ANY(%s)
                """, (self.index_version, seeds))
                by_seed = defaultdict(list)
                for source_item, target_item, score in cursor.fetchall():
                    by_seed[int(source_item)].append((int(target_item), float(score)))
                return policy.ranked(policy.covisit_scores(seeds, lambda seed: by_seed.get(seed, ())), limit)
            elif source in ("category", "brand"):
                values = policy.preferred_values(context, source)
                if not values:
                    return []
                table = "reco_category_candidates" if source == "category" else "reco_brand_candidates"
                column = "category_key" if source == "category" else "brand_key"
                cursor.execute(f"SELECT product_id, MAX(score) FROM {table} WHERE {column} = ANY(%s) AND bundle_version = %s GROUP BY product_id ORDER BY MAX(score) DESC, product_id LIMIT %s",
                               (values, self.bundle, limit))
            elif source == "repeat":
                repeated = context.get("profile", {}).get("repeat", {})
                return sorted(((int(item), float(value["count"])) for item, value in repeated.items()), key=lambda row: (-row[1], row[0]))[:limit]
            elif source == "semantic":
                seeds = list(context.get("recent_items", ())[-policy.SEED_ITEMS:])
                if not seeds:
                    return []
                expected = Path(os.environ["RECO_SEMANTIC_SNAPSHOT"]).stem.rsplit("-", 1)[-1]
                cursor.execute("SELECT version FROM reco_semantic_control WHERE id=1")
                current = cursor.fetchone()
                if not current or current[0] != expected:
                    raise RuntimeError(f"semantic index version mismatch: expected {expected}, published {current}")
                cursor.execute("""SELECT n.source_item, n.target_item, n.similarity
                    FROM reco_semantic_neighbors n
                    JOIN reco_product_embedding e ON e.product_id=n.target_item AND e.is_searchable
                    WHERE n.source_item = ANY(%s)
                    AND n.index_version = (SELECT version FROM reco_semantic_control WHERE id=1)""", (seeds,))
                by_seed = defaultdict(list)
                for seed, target, score in cursor.fetchall():
                    by_seed[int(seed)].append((int(target), float(score)))
                self._semantic_scores = policy.semantic_scores(seeds, lambda seed: by_seed.get(seed, ()))
                return policy.ranked(self._semantic_scores, limit)
            elif source == "trending":
                cursor.execute("""
                    SELECT product_id, score FROM reco_rt_trending
                    WHERE scope_type='global' AND scope_key='all'
                      AND EXISTS (SELECT 1 FROM reco_rt_trending_versions v
                                  WHERE v.scope_type='global' AND v.scope_key='all'
                                    AND v.epoch=%s)
                    ORDER BY rank LIMIT %s
                """, (self.stream_epoch, limit))
                realtime = cursor.fetchall()
                if not realtime:
                    cursor.execute("""SELECT product_id,score FROM reco_bundle_trending
                        WHERE bundle_version=%s ORDER BY rank LIMIT %s""", (self.bundle, limit))
                else:
                    return [(int(item), float(score)) for item, score in realtime]
            else:
                raise ValueError(f"unknown source: {source}")
            return [(int(item), float(score)) for item, score in cursor.fetchall()]

    def fallback_products(self, context, limit):
        return [item for item, _ in self.candidates("trending", context, limit)]

    def active_products(self, context, candidate_ids=None):
        if not candidate_ids:
            return set()
        with self.connection.cursor() as cursor:
            cursor.execute("""
                SELECT product_id, payload, category_key, brand_key
                FROM reco_product WHERE observed_active=true AND product_id=ANY(%s)
            """, (list(candidate_ids),))
            for item, payload, category, brand in cursor:
                self._products[item] = {**payload, "category_key": category, "brand_key": brand}
            cursor.execute("""SELECT product_id,title,attributes FROM reco_product_embedding
                WHERE is_searchable AND product_id=ANY(%s)""", (list(candidate_ids),))
            for item, title, attributes in cursor:
                if item not in self._products:
                    attributes = attributes or {}
                    self._products[item] = {"title": title,
                        "category_key": attributes.get("category"),
                        "brand_key": attributes.get("brand")}
        return set(self._products)

    def product(self, product_id, context):
        return self._products.get(product_id, {})

    def semantic_similarity(self, product_id, context):
        return getattr(self, "_semantic_scores", {}).get(product_id, 0.0)
