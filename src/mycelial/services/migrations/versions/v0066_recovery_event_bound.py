"""Capture operator event-schema first bounds under its separate producer identity."""

from alembic import op

revision = "0066_recovery_event_bound"
down_revision = "0065_recovery_config_export"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Pin planned clocks and require event-schema admission and completion atomically."""
    op.execute("""
    CREATE OR REPLACE FUNCTION control.pin_event_configuration() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE seconds integer; planned jsonb;
    BEGIN
        IF NEW.collected_at IS NULL OR NEW.original_delete_by IS NULL
            OR NEW.effective_delete_by IS NULL OR NEW.sha256 IS NULL THEN
            RAISE EXCEPTION 'event_configuration_unknown';
        END IF;
        SELECT p.configuration_seconds INTO seconds FROM control.retention_policy p
            WHERE p.singleton;
        IF seconds IS NULL THEN RAISE EXCEPTION 'configuration_retention_unconfigured'; END IF;
        NEW.collected_at:=control.first_retention_clock(
            'event_configuration',NEW.body_id,clock_timestamp());
        SELECT bound_plan INTO planned FROM control.recovery_retention_records
            WHERE record_kind='event_configuration' AND record_id=NEW.body_id;
        IF FOUND THEN
            NEW.original_delete_by:=(planned->>'originalDeleteBy')::timestamptz;
        ELSE
            NEW.original_delete_by:=least(NEW.original_delete_by,
                NEW.collected_at+seconds*interval '1 second');
        END IF;
        NEW.effective_delete_by:=least(NEW.effective_delete_by,NEW.original_delete_by,
            NEW.collected_at+seconds*interval '1 second');
        UPDATE control.recovery_retention_records SET admission_xid=pg_current_xact_id()::text
            WHERE record_kind='event_configuration' AND record_id=NEW.body_id;
        RETURN NEW;
    END $$;
    CREATE FUNCTION control.require_event_bound_completion() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE retained record; captured record;
    BEGIN
        IF NOT EXISTS(SELECT 1 FROM control.recovery_retention_enrollment
            WHERE record_kind='event_configuration') THEN RETURN NULL; END IF;
        SELECT * INTO retained FROM control.event_source_retention
            WHERE principal_id=NEW.principal_id AND source_id=NEW.source_id
                AND type_name=NEW.type_name AND type_version=NEW.type_version;
        IF NOT FOUND THEN RAISE EXCEPTION 'first_retention_admission_required'; END IF;
        SELECT * INTO captured FROM control.recovery_retention_records
            WHERE record_kind='event_configuration' AND record_id=retained.body_id;
        IF NOT FOUND OR captured.admission_xid IS DISTINCT FROM pg_current_xact_id()::text
            OR captured.completion_xid IS DISTINCT FROM captured.admission_xid
            OR captured.completion IS NULL
            OR retained.collected_at IS DISTINCT FROM
                (captured.bound_plan->>'collectedAt')::timestamptz
            OR retained.original_delete_by IS DISTINCT FROM
                (captured.bound_plan->>'originalDeleteBy')::timestamptz
            OR retained.effective_delete_by>
                (captured.completion->>'effectiveDeleteBy')::timestamptz
        THEN RAISE EXCEPTION 'first_retention_completion_required'; END IF;
        RETURN NULL;
    END $$;
    CREATE CONSTRAINT TRIGGER require_event_bound_completion AFTER INSERT ON control.event_sources
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION control.require_event_bound_completion();
    REVOKE ALL ON FUNCTION control.require_event_bound_completion() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard operator first clocks or independently signed event-schema evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
