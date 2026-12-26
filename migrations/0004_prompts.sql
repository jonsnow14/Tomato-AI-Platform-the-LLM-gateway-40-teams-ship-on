-- Phase 6. Prompt versions and eval comparisons. One active version per prompt.

ALTER TABLE teams ADD COLUMN pinned_prompt text;

CREATE TABLE prompts (
    id uuid PRIMARY KEY,
    name text NOT NULL UNIQUE,
    team_id uuid REFERENCES teams (id),
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT prompts_name_check CHECK (name ~ '^[A-Za-z][A-Za-z0-9_-]{0,63}$')
);

CREATE TABLE prompt_versions (
    id uuid PRIMARY KEY,
    prompt_id uuid NOT NULL REFERENCES prompts (id),
    version integer NOT NULL,
    template text NOT NULL,
    status text NOT NULL,
    response_schema jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT prompt_versions_version_check CHECK (version >= 1),
    CONSTRAINT prompt_versions_status_check CHECK (status IN ('draft', 'active')),
    CONSTRAINT prompt_versions_template_check CHECK (length(template) > 0),
    UNIQUE (prompt_id, version)
);

CREATE UNIQUE INDEX prompt_versions_one_active_idx
    ON prompt_versions (prompt_id)
    WHERE status = 'active';

CREATE TABLE eval_datasets (
    id uuid PRIMARY KEY,
    name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT eval_datasets_name_check CHECK (length(name) > 0)
);

CREATE TABLE eval_cases (
    id uuid PRIMARY KEY,
    dataset_id uuid NOT NULL REFERENCES eval_datasets (id),
    position integer NOT NULL,
    variables jsonb NOT NULL DEFAULT '{}',
    expected text,
    CONSTRAINT eval_cases_position_check CHECK (position >= 0),
    UNIQUE (dataset_id, position)
);

CREATE TABLE eval_runs (
    id uuid PRIMARY KEY,
    dataset_id uuid NOT NULL REFERENCES eval_datasets (id),
    prompt_name text NOT NULL,
    version_a integer NOT NULL,
    version_b integer NOT NULL,
    model_a text NOT NULL,
    model_b text NOT NULL,
    status text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT eval_runs_version_check CHECK (version_a >= 1 AND version_b >= 1),
    CONSTRAINT eval_runs_status_check CHECK (status IN ('pending', 'running', 'done', 'failed'))
);

CREATE INDEX eval_runs_pending_idx ON eval_runs (created_at) WHERE status = 'pending';

CREATE TABLE eval_results (
    id uuid PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES eval_runs (id),
    case_id uuid NOT NULL REFERENCES eval_cases (id),
    version integer NOT NULL,
    model text NOT NULL,
    accuracy numeric NOT NULL,
    latency_ms integer NOT NULL,
    inr numeric NOT NULL,
    answer text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT eval_results_accuracy_check CHECK (accuracy >= 0 AND accuracy <= 1),
    CONSTRAINT eval_results_latency_check CHECK (latency_ms >= 0),
    CONSTRAINT eval_results_inr_check CHECK (inr >= 0),
    UNIQUE (run_id, case_id, version, model)
);

CREATE TABLE eval_comparisons (
    id uuid PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES eval_runs (id),
    version integer NOT NULL,
    model text NOT NULL,
    accuracy numeric NOT NULL,
    mean_latency_ms numeric NOT NULL,
    total_inr numeric NOT NULL,
    CONSTRAINT eval_comparisons_accuracy_check CHECK (accuracy >= 0 AND accuracy <= 1),
    CONSTRAINT eval_comparisons_latency_check CHECK (mean_latency_ms >= 0),
    CONSTRAINT eval_comparisons_inr_check CHECK (total_inr >= 0),
    UNIQUE (run_id, version, model)
);
