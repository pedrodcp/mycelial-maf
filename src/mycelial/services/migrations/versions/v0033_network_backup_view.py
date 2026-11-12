"""Expose retained network configuration only through a fixed bounded body view."""

from alembic import op

from mycelial.services.control_backup_v33 import TABLES

revision = "0033_network_backup_view"
down_revision = "0032_configuration_recipients"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Grant no base access; fresh backup consent remains mandatory in the operator SDK."""
    op.execute("""
    CREATE VIEW backup.network_configuration_bodies WITH (security_barrier=true) AS
        SELECT r.body_id,r.agent_id,r.name,r.version,r.sha256,b.body,
            r.source_owner_id,r.recipient_principal_id,r.publisher_principal_id,
            r.source_collected_at,r.source_original_delete_by,r.collected_at,
            r.original_delete_by,r.effective_delete_by,
            least(r.effective_delete_by,r.original_delete_by,r.source_original_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second') AS delete_by
        FROM control.network_configuration_retention r
        JOIN payload.capability_bodies b USING(agent_id,name,version,sha256)
        CROSS JOIN control.retention_policy p CROSS JOIN control.instance i
        WHERE p.singleton AND i.singleton AND i.kind='network'
            AND p.configuration_seconds IS NOT NULL
            AND r.source_owner_id IS NOT NULL AND r.recipient_principal_id IS NOT NULL
            AND r.publisher_principal_id IS NOT NULL AND r.source_collected_at IS NOT NULL
            AND r.source_original_delete_by IS NOT NULL AND r.collected_at IS NOT NULL
            AND r.original_delete_by IS NOT NULL AND r.effective_delete_by IS NOT NULL
            AND least(r.effective_delete_by,r.original_delete_by,r.source_original_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second')>statement_timestamp()
            AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q
                WHERE q.kind='network_configuration' AND q.record_key=r.body_id::text);
    REVOKE ALL ON backup.network_configuration_bodies FROM PUBLIC;
    """)
    for table in TABLES:
        if table.name in {"configuration_claims", "approvals"}:
            op.get_bind().exec_driver_sql(table.view_sql())


def downgrade() -> None:
    """Never silently change the classification of an authenticated network archive."""
    raise RuntimeError("service_schema_downgrade_not_supported")
