"""Retain review decisions and versioned Datus reference SQL."""

from alembic import op

revision = "0009_reviewed_knowledge"
down_revision = "0008_asset_catalog"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""
        CREATE TABLE semantic_review (
            project_id text NOT NULL,
            version text NOT NULL,
            evidence_sha256 text NOT NULL,
            actor text NOT NULL,
            action text NOT NULL CHECK (action IN ('DRAFT','VALIDATED','PUBLISHED','DEPRECATED')),
            reason text NOT NULL,
            happened_at timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (project_id,version,action)
        )
    """)
    op.execute("""
        CREATE TABLE knowledge_review (
            id uuid PRIMARY KEY,
            owner text NOT NULL,
            project_id text NOT NULL,
            artifact_id uuid NOT NULL REFERENCES artifact(id),
            sha256 text NOT NULL,
            subject_name text NOT NULL,
            summary text NOT NULL,
            decision_reason text,
            status text NOT NULL CHECK (status IN ('CANDIDATE','REJECTED','SYNCING','PUBLISHED','FAILED')),
            updated_at timestamptz NOT NULL DEFAULT now(),
            UNIQUE(owner,project_id,sha256)
        )
    """)


def downgrade():
    op.drop_table("knowledge_review")
    op.drop_table("semantic_review")
