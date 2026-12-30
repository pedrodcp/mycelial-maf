"""Keep the history of each replacement of a lost network administrator."""

from alembic import op

from mycelial.services.control_backup_v107 import CHANGES

revision = "0107_administrator_recovery"
down_revision = "0106_restored_event_holds"
branch_labels = None
depends_on = None
phase = "expand"


def upgrade() -> None:
    """Add an append-only history whose newest number is the authority revision."""
    op.execute("""
    CREATE TABLE control.administrator_changes (
        revision bigint PRIMARY KEY CHECK(revision>=2),
        recovery_id uuid NOT NULL,
        action text NOT NULL CHECK(action IN ('fenced','restored')),
        administrator_id uuid NOT NULL REFERENCES control.principals,
        reason_code text NOT NULL CHECK(reason_code IN ('lost','compromised')),
        operator_role text NOT NULL,
        authenticated_at timestamptz,
        recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        UNIQUE(recovery_id,action),
        -- An administrator that was fenced or restored one time never returns.
        UNIQUE(administrator_id,action),
        CHECK((action='restored')=(authenticated_at IS NOT NULL)),
        CHECK((action='fenced')=(revision%2=0))
    );
    REVOKE ALL ON control.administrator_changes FROM PUBLIC;
    CREATE FUNCTION control.keep_administrator_changes() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog AS $$
    BEGIN
        IF TG_OP='INSERT' AND NEW.revision=(SELECT coalesce(max(revision),1)+1
            FROM control.administrator_changes) THEN RETURN NEW; END IF;
        RAISE EXCEPTION 'administrator_history_is_append_only';
    END $$;
    REVOKE ALL ON FUNCTION control.keep_administrator_changes() FROM PUBLIC;
    CREATE TRIGGER keep_administrator_changes BEFORE INSERT OR UPDATE OR DELETE
        ON control.administrator_changes
        FOR EACH ROW EXECUTE FUNCTION control.keep_administrator_changes();
    CREATE TRIGGER keep_all_administrator_changes BEFORE TRUNCATE
        ON control.administrator_changes
        FOR EACH STATEMENT EXECUTE FUNCTION control.keep_administrator_changes();
    """)
    op.get_bind().exec_driver_sql(CHANGES.view_sql())
    # A present exporter reads each classified view; it must not fail on the new one.
    op.execute("""
    REVOKE ALL ON backup.administrator_changes FROM PUBLIC;
    DO $$ DECLARE reader name; BEGIN
        FOR reader IN SELECT r.rolname FROM pg_class c
            CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid=a.grantee
            WHERE c.oid='backup.instance'::regclass AND a.privilege_type='SELECT'
                AND a.grantee<>c.relowner
        LOOP EXECUTE format('GRANT SELECT ON backup.administrator_changes TO %I',reader);
        END LOOP;
    END $$
    """)


def downgrade() -> None:
    """Never forget which administrator lost its authority."""
    raise RuntimeError("service_schema_downgrade_not_supported")
