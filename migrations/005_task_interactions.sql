CREATE TABLE IF NOT EXISTS task_interaction (
    waiting_attempt_id uuid PRIMARY KEY REFERENCES task_attempt(id),
    interaction_key text NOT NULL,
    questions jsonb NOT NULL,
    answers jsonb,
    answered_at timestamptz,
    resumed_attempt_id uuid UNIQUE REFERENCES task_attempt(id)
);
