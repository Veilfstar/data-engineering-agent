"""Track verified semantic versions and their native KB sync state."""

from alembic import op

revision = "0003_semantic_release"
down_revision = "0002_quality_audit"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE semantic_release (
            project_id text NOT NULL,
            model_path text NOT NULL,
            version text NOT NULL,
            source_sha256 text NOT NULL,
            git_ref text,
            evidence_sha256 text NOT NULL,
            reviewer text NOT NULL,
            status text NOT NULL,
            sync_token uuid,
            native_result jsonb,
            updated_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (project_id, model_path, version)
        )
    """)


def downgrade():
    op.drop_table("semantic_release")
