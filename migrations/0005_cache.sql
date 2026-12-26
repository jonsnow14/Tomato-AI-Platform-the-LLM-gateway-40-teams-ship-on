-- Phase 7. Per-team semantic cache. The worker inserts rows. The gateway only reads.

CREATE EXTENSION IF NOT EXISTS vector;

ALTER TABLE teams ADD COLUMN cache_enabled boolean NOT NULL DEFAULT true;
ALTER TABLE teams ADD COLUMN cache_ttl_seconds integer NOT NULL DEFAULT 600;
ALTER TABLE teams ADD COLUMN cache_threshold numeric NOT NULL DEFAULT 0.97;

ALTER TABLE teams ADD CONSTRAINT teams_cache_ttl_check CHECK (cache_ttl_seconds >= 0);
ALTER TABLE teams ADD CONSTRAINT teams_cache_threshold_check
    CHECK (cache_threshold >= 0 AND cache_threshold <= 1);

CREATE TABLE cache_entries (
    id uuid PRIMARY KEY,
    request_id uuid NOT NULL UNIQUE,
    team_id uuid NOT NULL REFERENCES teams (id),
    embedding vector(384) NOT NULL,
    user_text text NOT NULL,
    answer text NOT NULL,
    prompt_tokens integer NOT NULL,
    completion_tokens integer NOT NULL,
    inr numeric NOT NULL,
    policy_key text NOT NULL,
    system_hash text NOT NULL,
    schema_hash text NOT NULL,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT cache_entries_tokens_check CHECK (prompt_tokens >= 0 AND completion_tokens >= 0),
    CONSTRAINT cache_entries_text_check CHECK (length(user_text) > 0 AND length(answer) > 0)
);

CREATE INDEX cache_entries_team_idx
    ON cache_entries (team_id, policy_key, system_hash, schema_hash, expires_at);

CREATE INDEX cache_entries_embedding_idx
    ON cache_entries USING hnsw (embedding vector_cosine_ops);
