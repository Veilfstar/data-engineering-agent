CREATE TABLE IF NOT EXISTS workflow_revision (
    workflow_id uuid REFERENCES workflow(id), revision int NOT NULL,
    reason text NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workflow_id, revision)
);
INSERT INTO workflow_revision (workflow_id,revision,reason)
SELECT id,1,'Created workflow' FROM workflow ON CONFLICT DO NOTHING;
