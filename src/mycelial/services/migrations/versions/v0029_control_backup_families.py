"""Classify every current control family without exposing private JSON values."""

from alembic import op

from mycelial.services.control_backup_v29 import TABLES

revision = "0029_control_backup_families"
down_revision = "0028_configuration_claims"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Create fixed barrier projections; the exporter receives no source-table grants."""
    connection = op.get_bind()
    for table in TABLES:
        # The SQL compiler accepts only this version's immutable literal profiles.
        # Driver SQL avoids interpreting timestamp-format colons as bind parameters.
        connection.exec_driver_sql(table.view_sql())
    connection.exec_driver_sql("REVOKE ALL ON ALL TABLES IN SCHEMA backup FROM PUBLIC")


def downgrade() -> None:
    """Never silently revert an authenticated archive's classified table set."""
    raise RuntimeError("service_schema_downgrade_not_supported")
