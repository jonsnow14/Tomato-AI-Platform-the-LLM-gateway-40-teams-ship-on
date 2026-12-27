-- Isolated, expiring public demo sessions. All demo model calls use the mock provider.
CREATE TABLE demo_sessions (
    team_id uuid PRIMARY KEY REFERENCES teams (id),
    prompt_name text NOT NULL UNIQUE,
    order_id text NOT NULL UNIQUE,
    dataset_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL
);

ALTER TABLE eval_runs ADD COLUMN demo_team_id uuid REFERENCES demo_sessions (team_id);
