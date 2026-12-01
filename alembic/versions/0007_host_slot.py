from alembic import op

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        "CREATE TABLE host_slot (host text PRIMARY KEY, next_request_at timestamptz NOT NULL)"
    )


def downgrade() -> None:
    op.execute("DROP TABLE host_slot")
