"""Persist formal evaluation requests separately from evaluator results."""

from alembic import op

revision = "0005_evaluation_requests"
down_revision = "0004_evaluation_records"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE evaluation_request (
            id uuid PRIMARY KEY,
            owner text NOT NULL,
            request_key uuid NOT NULL,
            spec jsonb NOT NULL,
            acceptance_sha256 text NOT NULL,
            status text NOT NULL CHECK (status IN ('QUEUED','RUNNING','COMPLETED','FAILED','UNKNOWN')),
            result_ids uuid[] NOT NULL DEFAULT '{}',
            error_category text,
            created_at timestamptz NOT NULL DEFAULT now(),
            started_at timestamptz,
            finished_at timestamptz,
            UNIQUE (owner, request_key)
        )
    """)


def downgrade():
    op.drop_table("evaluation_request")
