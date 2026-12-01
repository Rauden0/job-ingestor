from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE adapter_setting (
            kind        text NOT NULL,
            name        text NOT NULL,
            value       jsonb NOT NULL,
            updated_at  timestamptz NOT NULL DEFAULT now(),
            PRIMARY KEY (kind, name)
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE adapter_setting")
