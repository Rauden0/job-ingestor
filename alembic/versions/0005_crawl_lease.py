from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE source ADD COLUMN leased_until timestamptz")


def downgrade() -> None:
    op.execute("ALTER TABLE source DROP COLUMN leased_until")
