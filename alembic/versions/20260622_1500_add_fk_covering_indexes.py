"""add covering indexes for two unindexed foreign keys

Revision ID: 20260622_1500
Revises: 20260610_1000
Create Date: 2026-06-22 15:00:00

Clears the two ``unindexed_foreign_keys`` (0001) findings from the Supabase
performance advisor. A foreign key without a covering index forces a
sequential scan of the child table whenever the parent row is updated or
deleted (Postgres has to find referencing rows to enforce / cascade the
constraint), and makes the natural "give me the children of this parent"
lookup a seq scan too.

Two columns are affected:

- ``nowcast_verifications.observation_file_key`` → ``mrms_files.key``
  (ON DELETE CASCADE). The retention worker prunes old ``mrms_files`` rows
  continuously; without this index every such delete seq-scans
  ``nowcast_verifications`` to cascade. Low cost today (hundreds of rows)
  but it grows unbounded with verification history.
- ``webhook_deliveries.rule_id`` → ``alert_rules.id`` (ON DELETE SET NULL).
  Deleting a rule seq-scans the delivery log to NULL out its references.

Both child tables are small, so these build instantly under the normal
in-transaction migration path — no need for CREATE INDEX CONCURRENTLY.
Index names follow the existing ``ix_<table>_<column>`` convention.
"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op

revision: str = "20260622_1500"
down_revision: str | None = "20260610_1000"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index(
        "ix_nowcast_verifications_observation_file_key",
        "nowcast_verifications",
        ["observation_file_key"],
    )
    op.create_index(
        "ix_webhook_deliveries_rule_id",
        "webhook_deliveries",
        ["rule_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_webhook_deliveries_rule_id",
        table_name="webhook_deliveries",
    )
    op.drop_index(
        "ix_nowcast_verifications_observation_file_key",
        table_name="nowcast_verifications",
    )
