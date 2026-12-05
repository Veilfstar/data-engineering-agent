CREATE TABLE IF NOT EXISTS external_job (
    id uuid PRIMARY KEY, engine text NOT NULL, job_id text NOT NULL, run_id text NOT NULL,
    mode text NOT NULL, lifecycle_state text NOT NULL, detail jsonb NOT NULL DEFAULT '{}',
    started_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (engine, job_id, run_id)
);
CREATE TABLE IF NOT EXISTS approval (
    id uuid PRIMARY KEY, artifact_id uuid NOT NULL REFERENCES artifact(id),
    artifact_hash text NOT NULL, scope text NOT NULL, actor text NOT NULL,
    status text NOT NULL, reason text NOT NULL, expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
