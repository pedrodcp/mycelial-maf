"""Keep unpublished first-bound bodies outside the least-privilege backup boundary."""

from alembic import op
from psycopg import sql
from sqlalchemy import text

revision = "0065_recovery_config_export"
down_revision = "0064_recovery_first_bound"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Filter private views and expose only bounded public capture metadata for verification."""
    op.execute("""
    CREATE FUNCTION control.retention_record_exportable(k text,id uuid)
    RETURNS boolean LANGUAGE sql STABLE SECURITY DEFINER SET search_path=pg_catalog,control AS $$
        SELECT NOT EXISTS(SELECT 1 FROM control.recovery_retention_enrollment
            WHERE record_kind=k AND capture_gap)
        AND NOT EXISTS(SELECT 1 FROM control.recovery_retention_records
            WHERE record_kind=k AND record_id=id AND (intent_receipt IS NULL
                OR completion IS NULL OR terminal_receipt IS NULL))
    $$;
    REVOKE ALL ON FUNCTION control.retention_record_exportable(text,uuid) FROM PUBLIC;
    CREATE VIEW backup.retention_capture_metadata WITH (security_barrier=true) AS
        SELECT e.record_kind,r.record_id,r.profile_sha256,e.trust_sha256,r.bound_plan,
            r.intent_receipt,r.completion,r.terminal_receipt,e.capture_gap
        FROM control.recovery_retention_enrollment e
        LEFT JOIN control.recovery_retention_records r USING(record_kind)
        WHERE e.record_kind IN ('configuration_body','event_configuration','network_configuration');
    REVOKE ALL ON backup.retention_capture_metadata FROM PUBLIC;
    DO $$ DECLARE exporter record;
    BEGIN
        FOR exporter IN SELECT rolname FROM pg_roles WHERE NOT rolsuper
            AND has_table_privilege(oid,'backup.configuration_bodies','SELECT')
        LOOP
            EXECUTE format('GRANT SELECT ON backup.retention_capture_metadata TO %I',
                exporter.rolname);
            EXECUTE format('GRANT EXECUTE ON FUNCTION '
                'control.retention_record_exportable(text,uuid) TO %I',exporter.rolname);
        END LOOP;
    END $$;
    """)
    # Extend the existing migrator-owned definitions without duplicating their
    # complete owner/identity/expiry predicates. The definitions are trusted DDL,
    # never caller SQL. The new outer barrier preserves all original columns.
    for view, kind in (
        ("configuration_bodies", "configuration_body"),
        ("event_source_bodies", "event_configuration"),
        ("network_configuration_bodies", "network_configuration"),
    ):
        definition = (
            op.get_bind()
            .execute(
                text("SELECT pg_get_viewdef(CAST(:view AS regclass),true)"),
                {"view": "backup." + view},
            )
            .scalar_one()
            .rstrip()
            .removesuffix(";")
        )
        op.execute(
            sql.SQL(
                "CREATE OR REPLACE VIEW {} WITH (security_barrier=true) AS "
                "SELECT captured.* FROM ({}) captured WHERE "
                "control.retention_record_exportable({},captured.body_id)"
            )
            .format(sql.Identifier("backup", view), sql.SQL(definition), sql.Literal(kind))
            .as_string()
        )


def downgrade() -> None:
    """Never restore a backup path that bypasses first-bound publication."""
    raise RuntimeError("service_schema_downgrade_not_supported")
