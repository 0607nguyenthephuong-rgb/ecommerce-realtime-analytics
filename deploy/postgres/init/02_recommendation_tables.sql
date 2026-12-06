-- Recommendation serving tables (reco_*).
--
-- NOTE: despite the folder name "init", docker-compose.yml does NOT mount this
-- directory into /docker-entrypoint-initdb.d, so PostgreSQL never runs it on
-- its own. Apply it with scripts/setup_recommendation.sh. Every statement is
-- idempotent (IF NOT EXISTS), so re-running it on an existing volume is safe
-- and is how newly added indexes reach older databases.
CREATE TABLE IF NOT EXISTS reco_control (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  active_bundle text, active_index text, active_model text,
  data_as_of timestamptz, source_frontier timestamptz,
  stream_epoch bigint NOT NULL DEFAULT 1,
  updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO reco_control(singleton) VALUES (true) ON CONFLICT DO NOTHING;
ALTER TABLE reco_control ADD COLUMN IF NOT EXISTS stream_epoch bigint NOT NULL DEFAULT 1;

CREATE TABLE IF NOT EXISTS reco_rt_session (
  user_id bigint PRIMARY KEY, session_key text NOT NULL,
  epoch bigint NOT NULL, revision bigint NOT NULL,
  last_event_time timestamptz NOT NULL, payload jsonb NOT NULL,
  source_offsets jsonb NOT NULL DEFAULT '{}'::jsonb,
  published_at timestamptz NOT NULL DEFAULT now()
);
-- API-owned idempotency ledger for the lightweight online serving mode.
-- It is deliberately independent of Flink checkpoints.
CREATE TABLE IF NOT EXISTS reco_online_event (
  event_id text PRIMARY KEY, user_id bigint NOT NULL,
  event_time timestamptz NOT NULL, payload jsonb NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_reco_online_event_user_time
  ON reco_online_event(user_id, event_time DESC);
-- Lets the retention job (api.prune_online_events) find old rows without a scan.
CREATE INDEX IF NOT EXISTS ix_reco_online_event_received
  ON reco_online_event(received_at);
CREATE TABLE IF NOT EXISTS reco_online_recommendation (
  event_id text PRIMARY KEY REFERENCES reco_online_event(event_id),
  user_id bigint NOT NULL, payload jsonb NOT NULL,
  generated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_reco_online_recommendation_generated
  ON reco_online_recommendation(generated_at);
CREATE TABLE IF NOT EXISTS reco_rt_trending (
  scope_type text NOT NULL, scope_key text NOT NULL,
  product_id bigint NOT NULL, rank integer NOT NULL, score double precision NOT NULL,
  revision bigint NOT NULL, published_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (scope_type, scope_key, product_id)
);
CREATE INDEX IF NOT EXISTS ix_reco_trending_scope ON reco_rt_trending(scope_type,scope_key,rank);
CREATE TABLE IF NOT EXISTS reco_bundle_trending (
  bundle_version text NOT NULL, product_id bigint NOT NULL,
  rank integer NOT NULL, score double precision NOT NULL,
  PRIMARY KEY(bundle_version,product_id), UNIQUE(bundle_version,rank)
);
CREATE INDEX IF NOT EXISTS ix_reco_bundle_trending_rank ON reco_bundle_trending(bundle_version,rank);
CREATE TABLE IF NOT EXISTS reco_rt_trending_versions (
  scope_type text NOT NULL, scope_key text NOT NULL,
  epoch bigint NOT NULL, revision bigint NOT NULL,
  window_end timestamptz NOT NULL,
  PRIMARY KEY(scope_type,scope_key)
);

CREATE TABLE IF NOT EXISTS reco_user_profile (
  user_id bigint PRIMARY KEY, profile_version text NOT NULL,
  eligibility_valid_until timestamptz,
  data_as_of timestamptz NOT NULL, payload jsonb NOT NULL,
  published_at timestamptz NOT NULL DEFAULT now()
);
-- The previous profile of each user, kept by materialize (newest 3 per user)
-- for audit and rollback. reco_user_profile always holds the live version.
CREATE TABLE IF NOT EXISTS reco_user_profile_history (
  user_id bigint NOT NULL, profile_version text NOT NULL,
  eligibility_valid_until timestamptz, data_as_of timestamptz NOT NULL,
  payload jsonb NOT NULL, archived_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, profile_version)
);
CREATE TABLE IF NOT EXISTS reco_product (
  product_id bigint PRIMARY KEY, reference_version text NOT NULL,
  feature_version text NOT NULL, first_seen_time timestamptz NOT NULL,
  observed_active boolean NOT NULL, category_key text, brand_key text,
  payload jsonb NOT NULL, published_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_reco_product_category ON reco_product(category_key,observed_active);
CREATE INDEX IF NOT EXISTS ix_reco_product_brand ON reco_product(brand_key,observed_active);

CREATE TABLE IF NOT EXISTS reco_category_candidates (
  category_key text NOT NULL, rank integer NOT NULL,
  product_id bigint NOT NULL, score double precision NOT NULL,
  bundle_version text NOT NULL,
  PRIMARY KEY (category_key, rank), UNIQUE(category_key,product_id)
);
CREATE TABLE IF NOT EXISTS reco_brand_candidates (
  brand_key text NOT NULL, rank integer NOT NULL,
  product_id bigint NOT NULL, score double precision NOT NULL,
  bundle_version text NOT NULL,
  PRIMARY KEY (brand_key, rank), UNIQUE(brand_key,product_id)
);
CREATE TABLE IF NOT EXISTS reco_item_neighbors (
  index_version text NOT NULL, source_item bigint NOT NULL,
  target_item bigint NOT NULL, rank integer NOT NULL,
  score double precision NOT NULL, support bigint NOT NULL,
  PRIMARY KEY(index_version,source_item,target_item)
);
CREATE INDEX IF NOT EXISTS ix_reco_neighbors_rank ON reco_item_neighbors(index_version,source_item,rank);

CREATE TABLE IF NOT EXISTS reco_projection_offsets (
  consumer_group text NOT NULL, topic text NOT NULL, partition integer NOT NULL,
  next_offset bigint NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY(consumer_group,topic,partition)
);
CREATE TABLE IF NOT EXISTS reco_pipeline_runs (
  run_id text PRIMARY KEY, config_hash text NOT NULL, source_version bigint,
  data_as_of timestamptz NOT NULL, state text NOT NULL,
  manifest jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS reco_model_registry (
  model_version text PRIMARY KEY, dataset_version text NOT NULL,
  feature_schema_hash text NOT NULL, model_sha256 text NOT NULL,
  manifest jsonb NOT NULL, evaluation jsonb NOT NULL,
  registered_at timestamptz NOT NULL DEFAULT now()
);
