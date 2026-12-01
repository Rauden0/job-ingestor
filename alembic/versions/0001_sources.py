from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None

_SCHEMA = [
    """
    CREATE TABLE source (
        id                    serial PRIMARY KEY,
        kind                  text NOT NULL,
        slug                  text NOT NULL,
        settings              jsonb NOT NULL DEFAULT '{}',
        crawl_interval_s      integer NOT NULL,
        enabled               boolean NOT NULL DEFAULT true,
        next_crawl_at         timestamptz NOT NULL,
        last_success_at       timestamptz,
        consecutive_failures  integer NOT NULL DEFAULT 0,
        last_error            text,
        created_at            timestamptz NOT NULL DEFAULT now(),
        UNIQUE (kind, slug)
    )
    """,
    "CREATE INDEX source_due ON source (next_crawl_at) WHERE enabled",
    """
    CREATE TABLE posting_fingerprint (
        source_id     integer NOT NULL REFERENCES source(id) ON DELETE CASCADE,
        external_id   text NOT NULL,
        fingerprint   text NOT NULL,
        last_seen_at  timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (source_id, external_id)
    )
    """,
]


def upgrade() -> None:
    for statement in _SCHEMA:
        op.execute(statement)


def downgrade() -> None:
    op.execute("DROP TABLE posting_fingerprint, source")
