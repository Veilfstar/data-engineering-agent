CREATE TABLE IF NOT EXISTS workflow (
    id uuid PRIMARY KEY, project_id text NOT NULL, goal text NOT NULL,
    mode text NOT NULL, owner text NOT NULL, revision int NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS task (
    id uuid PRIMARY KEY, workflow_id uuid NOT NULL REFERENCES workflow(id),
    revision int NOT NULL, logical_key text NOT NULL, contract jsonb NOT NULL,
    status text NOT NULL DEFAULT 'PENDING', priority int NOT NULL DEFAULT 0,
    available_at timestamptz NOT NULL DEFAULT now(),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (workflow_id, revision, logical_key)
);
CREATE INDEX IF NOT EXISTS task_ready ON task (status, priority DESC, available_at, created_at);
CREATE TABLE IF NOT EXISTS task_dependency (
    task_id uuid REFERENCES task(id), depends_on_id uuid REFERENCES task(id),
    PRIMARY KEY (task_id, depends_on_id), CHECK (task_id <> depends_on_id)
);
CREATE TABLE IF NOT EXISTS task_attempt (
    id uuid PRIMARY KEY, task_id uuid NOT NULL REFERENCES task(id),
    attempt_no int NOT NULL, worker_id text NOT NULL,
    lease_token uuid NOT NULL, lease_until timestamptz NOT NULL,
    status text NOT NULL, session_id text, cursor int, error_code text,
    started_at timestamptz NOT NULL DEFAULT now(), finished_at timestamptz,
    UNIQUE (task_id, attempt_no)
);
CREATE TABLE IF NOT EXISTS artifact (
    id uuid PRIMARY KEY, attempt_id uuid NOT NULL REFERENCES task_attempt(id),
    logical_name text NOT NULL, relative_path text NOT NULL, sha256 text NOT NULL,
    media_type text NOT NULL, size bigint NOT NULL, validation_status text NOT NULL,
    UNIQUE (attempt_id, logical_name)
);
CREATE TABLE IF NOT EXISTS execution_event (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    workflow_id uuid NOT NULL REFERENCES workflow(id), task_id uuid REFERENCES task(id),
    attempt_id uuid REFERENCES task_attempt(id), kind text NOT NULL,
    payload jsonb NOT NULL DEFAULT '{}', created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS workflow_events ON execution_event (workflow_id, id);
