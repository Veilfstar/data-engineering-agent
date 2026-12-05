"""Index versioned assets from verified workflow reports."""

from alembic import op

revision = "0008_asset_catalog"
down_revision = "0007_sql_drafts"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE asset_catalog (
            owner text NOT NULL,
            project_id text NOT NULL,
            asset_id text NOT NULL,
            qualified_name text NOT NULL,
            version text NOT NULL,
            kind text NOT NULL CHECK (kind IN ('SOURCE', 'MODEL')),
            fields jsonb NOT NULL,
            grain jsonb,
            update_frequency text,
            source_sha256 text NOT NULL,
            quality_status text NOT NULL CHECK (quality_status IN ('NOT_EVALUATED', 'VALIDATED', 'BUILT')),
            artifact_id uuid NOT NULL REFERENCES artifact(id),
            indexed_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (owner, project_id, asset_id, version)
        )
    """)


def downgrade():
    op.drop_table("asset_catalog")
