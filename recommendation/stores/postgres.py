"""Snapshot-consistent PostgreSQL adapter for shared retrieval and features."""
from collections import defaultdict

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
        return set(self._products)

    def product(self, product_id, context):
        return self._products.get(product_id, {})
