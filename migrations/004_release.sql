ALTER TABLE approval ADD COLUMN IF NOT EXISTS decided_at timestamptz;
ALTER TABLE approval ADD COLUMN IF NOT EXISTS decision_reason text;
CREATE TABLE IF NOT EXISTS deployment (
    id uuid PRIMARY KEY REFERENCES approval(id),
    workflow_id uuid NOT NULL REFERENCES workflow(id), revision int NOT NULL,
    manifest jsonb NOT NULL, activated_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS one_pending_release_approval
    ON approval (artifact_id, scope) WHERE status = 'PENDING';
