"""Register formal suites, runs and per-case evidence without storing source data."""

from alembic import op

revision = "0004_evaluation_records"
down_revision = "0003_semantic_release"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE evaluation_suite (
            suite_id text NOT NULL,
            revision text NOT NULL,
            PRIMARY KEY (suite_id, revision)
        )
    """)
    op.execute("""
        CREATE TABLE evaluation_run (
            id uuid PRIMARY KEY,
            suite_id text NOT NULL,
            suite_revision text NOT NULL,
            experiment_group text,
            agent_revision text,
            data_sha256 text,
            model text,
            budget jsonb NOT NULL,
            status text NOT NULL CHECK (status IN ('COMPLETED','FAILED')),
            summary_ref text NOT NULL,
            finished_at timestamptz NOT NULL DEFAULT now(),
            FOREIGN KEY (suite_id, suite_revision) REFERENCES evaluation_suite(suite_id, revision)
        )
    """)
    op.execute("""
        CREATE TABLE evaluation_case_result (
            run_id uuid NOT NULL REFERENCES evaluation_run(id),
            task_id text NOT NULL,
            round integer NOT NULL CHECK (round > 0),
            status text NOT NULL CHECK (status IN ('COMPLETED','FAILED','TIMEOUT')),
            native_score jsonb,
            passed boolean,
            elapsed_ms bigint,
            tokens bigint,
            tool_calls bigint,
            error_category text,
            native_report_ref text,
            trace_ref text,
            PRIMARY KEY (run_id, task_id, round)
        )
    """)


def downgrade():
    op.drop_table("evaluation_case_result")
    op.drop_table("evaluation_run")
    op.drop_table("evaluation_suite")
