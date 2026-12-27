-- Authenticated verification runs use the private deterministic provider.
ALTER TABLE eval_runs ADD COLUMN judge_mock boolean NOT NULL DEFAULT false;
