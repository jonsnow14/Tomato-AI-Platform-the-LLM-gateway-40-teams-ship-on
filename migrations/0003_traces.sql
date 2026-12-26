-- Phase 5. One row per gateway request. The worker inserts after the response.

CREATE TABLE traces (
    request_id uuid PRIMARY KEY,
    team_id uuid NOT NULL REFERENCES teams (id),
    key_id uuid NOT NULL REFERENCES api_keys (id),
    requested_model text NOT NULL,
    outbound_model text NOT NULL DEFAULT '',
    policy text NOT NULL,
    provider text NOT NULL DEFAULT '',
    fallback_from text,
    prompt_tokens integer NOT NULL DEFAULT 0,
    completion_tokens integer NOT NULL DEFAULT 0,
    inr numeric NOT NULL DEFAULT 0,
    usage_source text NOT NULL DEFAULT 'none',
    latency_ms integer NOT NULL DEFAULT 0,
    ttft_ms integer,
    cache_hit boolean NOT NULL DEFAULT false,
    pii_redactions integer NOT NULL DEFAULT 0,
    breaker_bypassed boolean NOT NULL DEFAULT false,
    status text NOT NULL,
    error_type text,
    messages jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT traces_tokens_check CHECK (prompt_tokens >= 0 AND completion_tokens >= 0),
    CONSTRAINT traces_latency_check CHECK (latency_ms >= 0),
    CONSTRAINT traces_redactions_check CHECK (pii_redactions >= 0),
    CONSTRAINT traces_status_check CHECK (status IN ('success', 'error')),
    CONSTRAINT traces_usage_source_check CHECK (usage_source IN ('provider', 'estimated', 'none'))
);

CREATE INDEX traces_team_created_idx ON traces (team_id, created_at DESC);
