-- Phase 1. Teams and hashed API keys. The plaintext key is returned once.

CREATE TABLE teams (
    id uuid PRIMARY KEY,
    name text NOT NULL,
    rpm integer NOT NULL,
    budget_inr numeric NOT NULL,
    budget_tokens bigint NOT NULL,
    blocked_topics text[] NOT NULL DEFAULT '{}',
    policy text NOT NULL DEFAULT 'best_quality',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT teams_rpm_check CHECK (rpm >= 0),
    CONSTRAINT teams_budget_inr_check CHECK (budget_inr >= 0),
    CONSTRAINT teams_budget_tokens_check CHECK (budget_tokens >= 0),
    CONSTRAINT teams_policy_check CHECK (policy IN ('cheapest', 'fastest', 'best_quality'))
);

CREATE TABLE api_keys (
    id uuid PRIMARY KEY,
    team_id uuid NOT NULL REFERENCES teams (id),
    key_hash text NOT NULL UNIQUE,
    rpm integer NOT NULL,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT api_keys_rpm_check CHECK (rpm >= 0)
);
