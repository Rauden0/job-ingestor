from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE source
            ADD COLUMN last_attempt_at timestamptz,
            ADD COLUMN last_failure_at timestamptz,
            ADD COLUMN last_listed integer
        """
    )


def downgrade() -> None:
    op.execute(
        """
        ALTER TABLE source
            DROP COLUMN last_attempt_at,
            DROP COLUMN last_failure_at,
            DROP COLUMN last_listed
        """
    )
