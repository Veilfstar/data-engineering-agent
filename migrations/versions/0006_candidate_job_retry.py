"""Link controlled candidate reruns to their preceding failed Airflow run."""

from alembic import op

revision = "0006_candidate_job_retry"
down_revision = "0005_evaluation_requests"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        ALTER TABLE external_job
        ADD COLUMN retry_of uuid REFERENCES external_job(id),
        ADD COLUMN retry_reason text,
        ADD CONSTRAINT valid_candidate_retry CHECK (
            (retry_of IS NULL AND retry_reason IS NULL)
            OR (mode='candidate' AND retry_of IS NOT NULL AND retry_reason IS NOT NULL
                AND length(trim(retry_reason)) BETWEEN 1 AND 500)
        )
    """)


def downgrade():
    op.execute("ALTER TABLE external_job DROP CONSTRAINT valid_candidate_retry, DROP COLUMN retry_reason, DROP COLUMN retry_of")
