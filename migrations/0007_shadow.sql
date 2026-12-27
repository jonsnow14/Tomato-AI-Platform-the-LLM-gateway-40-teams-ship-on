-- Phase 10. Admin teams can refill, and a shadow call is stored beside the primary.

ALTER TABLE teams ADD COLUMN budget_refill boolean NOT NULL DEFAULT false;
ALTER TABLE teams ADD COLUMN shadow_model text;

CREATE TABLE shadow_comparisons (
    request_id uuid PRIMARY KEY,
    team_id uuid NOT NULL REFERENCES teams (id),
    provider text NOT NULL,
    shadow_model text NOT NULL,
    output_length integer NOT NULL DEFAULT 0,
    latency_ms integer NOT NULL DEFAULT 0,
    inr numeric NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT shadow_length_check CHECK (output_length >= 0),
    CONSTRAINT shadow_latency_check CHECK (latency_ms >= 0)
);

CREATE INDEX shadow_team_created_idx ON shadow_comparisons (team_id, created_at DESC);
