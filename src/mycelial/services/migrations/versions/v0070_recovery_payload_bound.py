"""Bind fixed payload owners and separately collected task metadata/input parts."""

from alembic import op

revision = "0070_recovery_payload_bound"
down_revision = "0069_recovery_history_bound"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Require first intents and atomic completions without retaining private bytes in custody."""
    op.execute("""
    CREATE OR REPLACE FUNCTION control.retention_record_exists(k text,key text) RETURNS boolean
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
            p.task_id::text=key OR (p.task_id::text||'/input'=key AND EXISTS(
                SELECT 1 FROM control.work_tasks t
                    WHERE t.task_id=p.task_id AND t.input_received)));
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

    CREATE FUNCTION control.admit_task_payload() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE source_key text; captured record; input_part boolean;
    BEGIN
        input_part:=CASE WHEN TG_OP='INSERT' THEN (SELECT input_received FROM control.work_tasks
            WHERE task_id=NEW.task_id) ELSE OLD.input IS NULL AND NEW.input IS NOT NULL END;
        FOR source_key IN SELECT NEW.task_id::text WHERE TG_OP='INSERT'
            UNION ALL SELECT NEW.task_id::text||'/input' WHERE input_part LOOP
            SELECT * INTO captured FROM control.recovery_retention_records
                WHERE record_kind='task_input' AND record_key_sha256=
                    encode(sha256(convert_to(to_jsonb(source_key)::text,'UTF8')),'hex');
            IF NOT FOUND THEN
                IF EXISTS(SELECT 1 FROM control.recovery_retention_enrollment
                    WHERE record_kind='task_input') THEN
                    RAISE EXCEPTION 'first_retention_intent_required';
                END IF;
            ELSE
                IF captured.intent_receipt IS NULL THEN
                    RAISE EXCEPTION 'first_retention_intent_required';
                END IF;
                UPDATE control.recovery_retention_records
                    SET admission_xid=pg_current_xact_id()::text
                    WHERE record_kind=captured.record_kind AND record_id=captured.record_id;
            END IF;
        END LOOP;
        RETURN NEW;
    END $$;
    CREATE TRIGGER admit_task_payload AFTER INSERT OR UPDATE OF input ON payload.work_tasks
        FOR EACH ROW EXECUTE FUNCTION control.admit_task_payload();
    CREATE FUNCTION control.pin_task_input_first_clock() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog AS $$
    BEGIN
        IF OLD.input_collected_at IS NOT NULL AND
            (NEW.input_collected_at IS DISTINCT FROM OLD.input_collected_at OR
             NEW.input_delete_by IS NULL OR NEW.input_delete_by>OLD.input_delete_by) THEN
            RAISE EXCEPTION 'immutable_task_input_clock';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER pin_task_input_first_clock BEFORE UPDATE ON control.work_tasks
        FOR EACH ROW EXECUTE FUNCTION control.pin_task_input_first_clock();
    CREATE TRIGGER admit_work_request AFTER INSERT ON payload.work_requests
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('work_request','requester_id','request_id');
    CREATE TRIGGER admit_worker_result AFTER INSERT ON payload.worker_results
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('worker_result','task_id');
    CREATE TRIGGER admit_plan_body AFTER INSERT ON payload.plan_bodies
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('plan_body','attempt_id');
    CREATE TRIGGER admit_broker_action AFTER INSERT ON payload.broker_actions
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('broker_action','action_id');
    CREATE TRIGGER admit_validation AFTER INSERT ON payload.result_validations
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('validation','validation_id');
    CREATE TRIGGER admit_performance AFTER INSERT ON control.performance_samples
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('performance','sample_id');
    CREATE TRIGGER admit_observation AFTER INSERT ON control.observations
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('observation','observation_id');
    CREATE FUNCTION control.admit_broker_result() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE captured record;
    BEGIN
        IF NEW.result IS NULL OR OLD.result IS NOT NULL THEN RETURN NEW; END IF;
        SELECT * INTO captured FROM control.recovery_retention_records
            WHERE record_kind='broker_result' AND record_id=NEW.action_id;
        IF NOT FOUND THEN
            IF EXISTS(SELECT 1 FROM control.recovery_retention_enrollment
                WHERE record_kind='broker_result') THEN
                RAISE EXCEPTION 'first_retention_intent_required';
            END IF;
        ELSE
            IF captured.intent_receipt IS NULL THEN
                RAISE EXCEPTION 'first_retention_intent_required';
            END IF;
            UPDATE control.recovery_retention_records SET admission_xid=pg_current_xact_id()::text
                WHERE record_kind=captured.record_kind AND record_id=captured.record_id;
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER admit_broker_result AFTER UPDATE OF result ON payload.broker_actions
        FOR EACH ROW EXECUTE FUNCTION control.admit_broker_result();
    REVOKE ALL ON FUNCTION control.admit_task_payload(),control.pin_task_input_first_clock(),
        control.admit_broker_result() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Preserve actual private-payload first facts and their immutable clocks."""
    raise RuntimeError("service_schema_downgrade_not_supported")
