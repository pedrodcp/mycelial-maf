"""Capture actual network configuration bodies beneath their first source/local bounds."""

from alembic import op

revision = "0067_recovery_network_bound"
down_revision = "0066_recovery_event_bound"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Require the independently planned copy clock and actual atomic body completion."""
    op.execute("""
    CREATE OR REPLACE FUNCTION control.pin_network_configuration() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE seconds integer; planned jsonb;
    BEGIN
        SELECT configuration_seconds INTO seconds FROM control.retention_policy WHERE singleton;
        IF seconds IS NULL OR NEW.source_collected_at IS NULL
            OR NEW.source_original_delete_by IS NULL OR NEW.effective_delete_by IS NULL THEN
            RAISE EXCEPTION 'configuration_retention_unconfigured';
        END IF;
        NEW.collected_at:=control.first_retention_clock(
            'network_configuration',NEW.body_id,clock_timestamp());
        SELECT bound_plan INTO planned FROM control.recovery_retention_records
            WHERE record_kind='network_configuration' AND record_id=NEW.body_id;
        IF FOUND THEN
            NEW.original_delete_by:=(planned->>'originalDeleteBy')::timestamptz;
            IF NEW.original_delete_by>NEW.source_original_delete_by THEN
                RAISE EXCEPTION 'first_retention_source_mismatch';
            END IF;
        ELSE
            NEW.original_delete_by:=least(NEW.original_delete_by,
                NEW.collected_at+seconds*interval '1 second',NEW.source_original_delete_by);
        END IF;
        NEW.effective_delete_by:=least(NEW.effective_delete_by,NEW.original_delete_by,
            NEW.collected_at+seconds*interval '1 second',NEW.source_original_delete_by);
        RETURN NEW;
    END $$;
    CREATE FUNCTION control.admit_network_configuration_body() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE body uuid;
    BEGIN
        SELECT body_id INTO body FROM control.network_configuration_retention
            WHERE agent_id=NEW.agent_id AND name=NEW.name AND version=NEW.version
                AND sha256=NEW.sha256;
        IF NOT FOUND THEN
            IF EXISTS(SELECT 1 FROM control.recovery_retention_enrollment
                WHERE record_kind='network_configuration') THEN
                RAISE EXCEPTION 'network_configuration_provenance_required';
            END IF;
            RETURN NEW;
        END IF;
        PERFORM control.first_retention_clock('network_configuration',body,clock_timestamp());
        UPDATE control.recovery_retention_records SET admission_xid=pg_current_xact_id()::text
            WHERE record_kind='network_configuration' AND record_id=body;
        RETURN NEW;
    END $$;
    CREATE TRIGGER admit_network_configuration_body AFTER INSERT ON payload.capability_bodies
        FOR EACH ROW EXECUTE FUNCTION control.admit_network_configuration_body();
    CREATE FUNCTION control.require_network_bound_completion() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE retained record; captured record;
    BEGIN
        IF NOT EXISTS(SELECT 1 FROM control.recovery_retention_enrollment
            WHERE record_kind='network_configuration') THEN RETURN NULL; END IF;
        SELECT * INTO retained FROM control.network_configuration_retention
            WHERE agent_id=NEW.agent_id AND name=NEW.name AND version=NEW.version
                AND sha256=NEW.sha256;
        IF NOT FOUND THEN RAISE EXCEPTION 'first_retention_admission_required'; END IF;
        SELECT * INTO captured FROM control.recovery_retention_records
            WHERE record_kind='network_configuration' AND record_id=retained.body_id;
        IF NOT FOUND OR captured.admission_xid IS DISTINCT FROM pg_current_xact_id()::text
            OR captured.completion_xid IS DISTINCT FROM captured.admission_xid
            OR captured.completion IS NULL
            OR retained.collected_at IS DISTINCT FROM
                (captured.bound_plan->>'collectedAt')::timestamptz
            OR retained.original_delete_by IS DISTINCT FROM
                (captured.bound_plan->>'originalDeleteBy')::timestamptz
            OR retained.effective_delete_by>
                (captured.completion->>'effectiveDeleteBy')::timestamptz
            OR NOT EXISTS(SELECT 1 FROM payload.capability_bodies b
                WHERE b.agent_id=NEW.agent_id AND b.name=NEW.name AND b.version=NEW.version
                    AND b.sha256=NEW.sha256)
        THEN RAISE EXCEPTION 'first_retention_completion_required'; END IF;
        RETURN NULL;
    END $$;
    CREATE CONSTRAINT TRIGGER require_network_bound_completion
        AFTER INSERT ON payload.capability_bodies DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION control.require_network_bound_completion();
    REVOKE ALL ON FUNCTION control.admit_network_configuration_body(),
        control.require_network_bound_completion() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard first copy clocks or independent body completion evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
