"""Register the existing platform schema as the Alembic baseline."""

from pathlib import Path

from alembic import op

revision = "0001_platform_baseline"
down_revision = None
branch_labels = None
depends_on = None

BASELINE = (
    "001_workflows.sql",
    "002_operations.sql",
    "003_revisions.sql",
    "004_release.sql",
    "005_task_interactions.sql",
)


def upgrade():
    directory = Path(__file__).resolve().parents[1]
    for filename in BASELINE:
        sql = (directory / filename).read_text(encoding="utf-8")
        op.get_bind().exec_driver_sql(sql)


def downgrade():
    raise NotImplementedError("The imported baseline has no automatic downgrade")
