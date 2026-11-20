"""Require atomic command first bounds and preallocate monotonic safety gaps."""

from alembic import op

revision = "0068_recovery_record_bound"
down_revision = "0067_recovery_network_bound"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep mandatory denial independent of custody availability and new storage quota."""
    op.execute("""
    ALTER TABLE control.retention_health ADD COLUMN capture_gap boolean NOT NULL DEFAULT false;
    CREATE FUNCTION control.pin_record_gap() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog AS $$
    BEGIN
        IF OLD.capture_gap AND NOT NEW.capture_gap THEN
            RAISE EXCEPTION 'immutable_retention_capture_gap';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER pin_record_gap BEFORE UPDATE ON control.retention_health
        FOR EACH ROW EXECUTE FUNCTION control.pin_record_gap();
    CREATE FUNCTION control.retention_record_exists(k text,key text) RETURNS boolean
    LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,control,payload AS $$
    BEGIN
        CASE k
        WHEN 'command_result' THEN RETURN EXISTS(SELECT 1 FROM payload.command_results p WHERE
            p.result_id::text=key);
        WHEN 'safety_result' THEN RETURN EXISTS(SELECT 1 FROM payload.safety_command_results p
            WHERE p.result_id::text=key);
        WHEN 'disclosure_decision' THEN RETURN EXISTS(SELECT 1 FROM payload.disclosure_decisions p
            WHERE p.disclosure_id::text=key);
        WHEN 'disclosure_offer' THEN RETURN EXISTS(SELECT 1 FROM payload.disclosure_offers p WHERE
            p.receipt_id::text=key);
        WHEN 'disclosure_send' THEN RETURN EXISTS(SELECT 1 FROM payload.disclosure_sends p WHERE
            p.action_id::text=key);
        WHEN 'work_attempt' THEN RETURN EXISTS(SELECT 1 FROM payload.work_attempts p WHERE
            p.action_id::text=key);
        WHEN 'membership_event' THEN RETURN EXISTS(SELECT 1 FROM payload.membership_change_events
            p WHERE p.event_id::text=key);
        WHEN 'membership_reason' THEN RETURN EXISTS(SELECT 1 FROM payload.membership_reasons p
            WHERE p.agent_id::text||'/'||p.revision::text=key);
        WHEN 'inbox' THEN RETURN EXISTS(SELECT 1 FROM control.inbox p WHERE p.receipt_id::text=key);
        WHEN 'outbox' THEN RETURN EXISTS(SELECT 1 FROM control.outbox p WHERE
            p.intent_id::text=key);
        WHEN 'work_request' THEN RETURN EXISTS(SELECT 1 FROM payload.work_requests p WHERE
            p.requester_id::text||'/'||p.request_id::text=key);
        WHEN 'task_input' THEN RETURN EXISTS(SELECT 1 FROM payload.work_tasks p WHERE
            p.task_id::text=key AND p.input IS NOT NULL);
        WHEN 'worker_result' THEN RETURN EXISTS(SELECT 1 FROM payload.worker_results p WHERE
            p.task_id::text=key);
        WHEN 'plan_body' THEN RETURN EXISTS(SELECT 1 FROM payload.plan_bodies p WHERE
            p.attempt_id::text=key);
        WHEN 'broker_action' THEN RETURN EXISTS(SELECT 1 FROM payload.broker_actions p WHERE
            p.action_id::text=key);
        WHEN 'broker_result' THEN RETURN EXISTS(SELECT 1 FROM payload.broker_actions p WHERE
            p.action_id::text=key AND p.result IS NOT NULL);
        WHEN 'validation' THEN RETURN EXISTS(SELECT 1 FROM payload.result_validations p WHERE
            p.validation_id::text=key);
        WHEN 'performance' THEN RETURN EXISTS(SELECT 1 FROM control.performance_samples p WHERE
            p.sample_id::text=key);
        WHEN 'observation' THEN RETURN EXISTS(SELECT 1 FROM control.observations p WHERE
            p.observation_id::text=key);
        ELSE RAISE EXCEPTION 'invalid_retention_kind'; END CASE;
    END $$;
    CREATE FUNCTION control.admit_private_retention_record() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE captured record; key text; source jsonb;
    BEGIN
        source:=to_jsonb(NEW);
        key:=source->>TG_ARGV[1];
        IF TG_NARGS=3 THEN key:=key||'/'||(source->>TG_ARGV[2]); END IF;
        SELECT * INTO captured FROM control.recovery_retention_records
            WHERE record_kind=TG_ARGV[0] AND record_key_sha256=
                encode(sha256(convert_to(to_jsonb(key)::text,'UTF8')),'hex');
        IF NOT FOUND THEN
            IF EXISTS(SELECT 1 FROM control.recovery_retention_enrollment
                WHERE record_kind=TG_ARGV[0]) THEN
                RAISE EXCEPTION 'first_retention_intent_required';
            END IF;
            RETURN NEW;
        END IF;
        IF captured.intent_receipt IS NULL THEN
            RAISE EXCEPTION 'first_retention_intent_required';
        END IF;
        UPDATE control.recovery_retention_records SET admission_xid=pg_current_xact_id()::text
            WHERE record_kind=captured.record_kind AND record_id=captured.record_id;
        RETURN NEW;
    END $$;
    CREATE TRIGGER admit_command_result AFTER INSERT ON payload.command_results
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('command_result','result_id');
    CREATE TRIGGER admit_safety_result AFTER INSERT ON payload.safety_command_results
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('safety_result','result_id');
    REVOKE ALL ON FUNCTION control.pin_record_gap(),control.retention_record_exists(text,text),
        control.admit_private_retention_record() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Preserve first clocks, actual completion, and permanent proof gaps."""
    raise RuntimeError("service_schema_downgrade_not_supported")
