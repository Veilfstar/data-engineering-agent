"""Record versioned quality rules and their run observations."""

from alembic import op

revision = "0002_quality_audit"
down_revision = "0001_platform_baseline"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE quality_rule (
            project_id text NOT NULL,
            rule_id text NOT NULL,
            version text NOT NULL,
            definition jsonb NOT NULL,
            PRIMARY KEY (project_id, rule_id, version)
        )
    """)
    op.execute("""
        CREATE TABLE quality_run (
            id uuid PRIMARY KEY REFERENCES task_attempt(id),
            project_id text NOT NULL,
            report_artifact_id uuid NOT NULL REFERENCES artifact(id),
            status text NOT NULL,
            error_code text,
            recorded_at timestamptz NOT NULL DEFAULT now()
        )
    """)
    op.execute("""
        CREATE TABLE quality_observation (
            run_id uuid NOT NULL REFERENCES quality_run(id),
            project_id text NOT NULL,
            rule_id text NOT NULL,
            version text NOT NULL,
            verdict text NOT NULL,
            observed_failures bigint,
            execution_seconds double precision,
            PRIMARY KEY (run_id, rule_id),
            FOREIGN KEY (project_id, rule_id, version) REFERENCES quality_rule(project_id, rule_id, version)
        )
    """)


def downgrade():
    op.drop_table("quality_observation")
    op.drop_table("quality_run")
    op.drop_table("quality_rule")
