"""Store immutable SQL drafts as revisions of an existing workflow artifact."""

from alembic import op

revision = "0007_sql_drafts"
down_revision = "0006_candidate_job_retry"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE sql_draft_revision (
            artifact_id uuid NOT NULL REFERENCES artifact(id),
            revision int NOT NULL CHECK (revision > 0),
            request_key uuid NOT NULL,
            source_revision int,
            source_sha256 text NOT NULL,
            sql_text text NOT NULL,
            sha256 text NOT NULL,
            reason text NOT NULL CHECK (length(btrim(reason)) BETWEEN 1 AND 500),
            actor text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (artifact_id, revision),
            UNIQUE (artifact_id, request_key),
            FOREIGN KEY (artifact_id, source_revision) REFERENCES sql_draft_revision(artifact_id, revision)
        )
    """)


def downgrade():
    op.drop_table("sql_draft_revision")
