from alembic import op

revision = "0006"
down_revision = "0005"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE source ADD COLUMN lease_token integer NOT NULL DEFAULT 0")


def downgrade() -> None:
    op.execute("ALTER TABLE source DROP COLUMN lease_token")
