"""Record actual finite SQL removals atomically using prepaid first-record bookkeeping."""

from alembic import op

revision = "0072_recovery_record_removal"
down_revision = "0071_recovery_task_input_parent"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep mandatory erasure independent of custody calls and new control quota."""
    op.execute("""

    ALTER TABLE control.recovery_retention_records
        ADD COLUMN removal_intent_receipt jsonb,
        ADD COLUMN removal_admission_xid varchar(20),
        ADD COLUMN removal_progress jsonb,
        ADD COLUMN removal_completion_xid varchar(20),
        ADD COLUMN removal_terminal_receipt jsonb,
        ADD COLUMN removal_gap boolean NOT NULL DEFAULT false,
        ADD CHECK(removal_intent_receipt IS NULL OR
            octet_length(removal_intent_receipt::text)<=3072),
        ADD CHECK(removal_progress IS NULL OR octet_length(removal_progress::text)<=8192),
        ADD CHECK(removal_terminal_receipt IS NULL OR
            octet_length(removal_terminal_receipt::text)<=3072);

    CREATE FUNCTION control.pin_record_removal_progress() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog AS $$
    BEGIN
        IF TG_OP='INSERT' THEN
            IF NEW.removal_intent_receipt IS NOT NULL OR NEW.removal_admission_xid IS NOT NULL
                OR NEW.removal_progress IS NOT NULL OR NEW.removal_completion_xid IS NOT NULL
                OR NEW.removal_terminal_receipt IS NOT NULL OR NEW.removal_gap THEN
                RAISE EXCEPTION 'record_removal_owner_required';
            END IF;
            RETURN NEW;
        END IF;
        IF (OLD.removal_intent_receipt IS NOT NULL AND
                NEW.removal_intent_receipt IS DISTINCT FROM OLD.removal_intent_receipt)
            OR (OLD.removal_progress IS NOT NULL AND
                NEW.removal_progress IS DISTINCT FROM OLD.removal_progress)
            OR (OLD.removal_terminal_receipt IS NOT NULL AND
                NEW.removal_terminal_receipt IS DISTINCT FROM OLD.removal_terminal_receipt)
            OR (OLD.removal_admission_xid IS NOT NULL AND
                NEW.removal_admission_xid IS DISTINCT FROM OLD.removal_admission_xid)
            OR (OLD.removal_completion_xid IS NOT NULL AND
                NEW.removal_completion_xid IS DISTINCT FROM OLD.removal_completion_xid)
            OR (OLD.removal_gap AND NOT NEW.removal_gap) THEN
            RAISE EXCEPTION 'immutable_record_removal';
        END IF;
        IF NEW.removal_terminal_receipt IS NOT NULL AND (NEW.removal_progress IS NULL
            OR NEW.removal_intent_receipt IS NULL OR NEW.removal_gap) THEN
            RAISE EXCEPTION 'record_removal_gap';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER pin_record_removal_progress BEFORE INSERT OR UPDATE
        ON control.recovery_retention_records FOR EACH ROW
        EXECUTE FUNCTION control.pin_record_removal_progress();

    CREATE FUNCTION control.complete_record_removal() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE actual record;
    BEGIN
        SELECT * INTO actual FROM control.recovery_retention_records
            WHERE record_kind=NEW.record_kind AND record_id=NEW.record_id;
        IF actual.removal_admission_xid IS NOT NULL AND (
            actual.removal_progress IS NULL OR actual.removal_completion_xid IS NULL
            OR actual.removal_completion_xid<>actual.removal_admission_xid) THEN
            RAISE EXCEPTION 'record_removal_completion_required';
        END IF;
        RETURN NULL;
    END $$;
    CREATE CONSTRAINT TRIGGER complete_record_removal AFTER UPDATE
        ON control.recovery_retention_records DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION control.complete_record_removal();

    CREATE FUNCTION control.record_retention_ref(k text,key text) RETURNS uuid
    LANGUAGE SQL STABLE SECURITY DEFINER SET search_path=pg_catalog,control AS $$
        SELECT record_id FROM control.recovery_retention_records WHERE record_kind=k AND
            ((k IN ('configuration_body','event_configuration','network_configuration')
                AND record_id::text=key) OR
             (k NOT IN ('configuration_body','event_configuration','network_configuration')
                AND record_key_sha256=encode(sha256(convert_to(to_jsonb(key)::text,'UTF8')),'hex')))
    $$;
    CREATE FUNCTION control.record_retention_bound(k text,key text) RETURNS timestamptz
    LANGUAGE SQL STABLE SECURITY DEFINER SET search_path=pg_catalog,control AS $$
        SELECT least((r.bound_plan->>'originalDeleteBy')::timestamptz,
            (r.bound_plan->>'effectiveDeleteBy')::timestamptz,
            (r.completion->>'effectiveDeleteBy')::timestamptz,
            (r.bound_plan->>'collectedAt')::timestamptz + make_interval(secs=>
                CASE r.bound_plan->>'contentRole' WHEN 'input' THEN p.input_seconds
                WHEN 'result' THEN p.result_seconds WHEN 'knowledge' THEN p.knowledge_seconds
                WHEN 'history' THEN p.history_seconds ELSE p.configuration_seconds END))
        FROM control.recovery_retention_records r CROSS JOIN control.retention_policy p
        WHERE r.record_kind=k AND r.record_id=control.record_retention_ref(k,key)
            AND r.completion IS NOT NULL
    $$;
    CREATE FUNCTION control.admit_record_removal(k text,key text) RETURNS void
    LANGUAGE SQL SECURITY DEFINER SET search_path=pg_catalog,control AS $$
        UPDATE control.recovery_retention_records SET
            removal_admission_xid=pg_current_xact_id()::text
            WHERE record_kind=k AND record_id=control.record_retention_ref(k,key)
                AND removal_progress IS NULL
    $$;
    CREATE FUNCTION control.mark_private_record_removal() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE body jsonb; key text;
    BEGIN
        body:=to_jsonb(OLD);
        IF TG_OP='UPDATE' THEN
            IF body->TG_ARGV[2]='null'::jsonb OR to_jsonb(NEW)->TG_ARGV[2]<>'null'::jsonb
            THEN RETURN NEW; END IF;
        END IF;
        key:=body->>TG_ARGV[1];
        IF TG_NARGS=4 THEN key:=key||'/'||(body->>TG_ARGV[3]); END IF;
        PERFORM control.admit_record_removal(TG_ARGV[0],key);
        RETURN NULL;
    END $$;
    CREATE FUNCTION control.mark_delivery_record_removal() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE k text;
    BEGIN
        IF OLD.body IS NULL OR NEW.body IS NOT NULL THEN RETURN NEW; END IF;
        SELECT record_kind INTO k FROM control.recovery_retention_records
            WHERE record_kind IN ('inbox','outbox') AND record_id=OLD.id;
        IF FOUND THEN PERFORM control.admit_record_removal(k,OLD.id::text); END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER mark_delivery_record_removal AFTER UPDATE OF body ON payload.deliveries
        FOR EACH ROW EXECUTE FUNCTION control.mark_delivery_record_removal();
    CREATE FUNCTION control.mark_configuration_record_removal() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE id uuid;
    BEGIN
        IF TG_TABLE_NAME='event_sources' THEN
            IF OLD.payload_schema IS NULL OR NEW.payload_schema IS NOT NULL THEN RETURN NEW; END IF;
            SELECT body_id INTO id FROM control.event_source_retention
                WHERE principal_id=OLD.principal_id AND source_id=OLD.source_id
                    AND type_name=OLD.type_name AND type_version=OLD.type_version;
            IF FOUND THEN PERFORM control.admit_record_removal('event_configuration',id::text); END
            IF;
        ELSE
            SELECT body_id INTO id FROM control.network_configuration_retention
                WHERE agent_id=OLD.agent_id AND name=OLD.name AND version=OLD.version
                    AND sha256=OLD.sha256;
            IF FOUND THEN PERFORM control.admit_record_removal('network_configuration',id::text);
            END IF;
        END IF;
        RETURN NULL;
    END $$;
    CREATE TRIGGER mark_event_configuration_removal AFTER UPDATE OF payload_schema
        ON control.event_sources FOR EACH ROW EXECUTE FUNCTION
            control.mark_configuration_record_removal();
    CREATE TRIGGER mark_network_configuration_removal AFTER DELETE ON payload.capability_bodies
        FOR EACH ROW EXECUTE FUNCTION control.mark_configuration_record_removal();
    CREATE TRIGGER remove_work_request_first_record AFTER DELETE ON payload.work_requests
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('work_request','requester_id','unused','request_id');
    CREATE TRIGGER remove_task_input_first_record AFTER DELETE ON payload.work_tasks
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('task_input','task_id','unused');
    CREATE TRIGGER remove_worker_result_first_record AFTER DELETE ON payload.worker_results
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('worker_result','task_id','unused');
    CREATE TRIGGER remove_plan_body_first_record AFTER DELETE ON payload.plan_bodies
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('plan_body','attempt_id','unused');
    CREATE TRIGGER remove_broker_action_first_record AFTER DELETE ON payload.broker_actions
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('broker_action','action_id','unused');
    CREATE TRIGGER remove_work_attempt_first_record AFTER DELETE ON payload.work_attempts
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('work_attempt','action_id','unused');
    CREATE TRIGGER remove_validation_first_record AFTER DELETE ON payload.result_validations
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('validation','validation_id','unused');
    CREATE TRIGGER remove_disclosure_decision_first_record AFTER DELETE ON
            payload.disclosure_decisions
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('disclosure_decision','disclosure_id','unused');
    CREATE TRIGGER remove_disclosure_send_first_record AFTER DELETE ON payload.disclosure_sends
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('disclosure_send','action_id','unused');
    CREATE TRIGGER remove_disclosure_offer_first_record AFTER DELETE ON payload.disclosure_offers
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('disclosure_offer','receipt_id','unused');
    CREATE TRIGGER remove_membership_event_first_record AFTER DELETE ON
            payload.membership_change_events
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('membership_event','event_id','unused');
    CREATE TRIGGER remove_membership_reason_first_record AFTER DELETE ON payload.membership_reasons
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('membership_reason','agent_id','unused','revision');
    CREATE TRIGGER remove_command_result_first_record AFTER DELETE ON payload.command_results
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('command_result','result_id','unused');
    CREATE TRIGGER remove_safety_result_first_record AFTER DELETE ON payload.safety_command_results
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('safety_result','result_id','unused');
    CREATE TRIGGER remove_configuration_body_first_record AFTER DELETE ON payload.definition_bodies
        FOR EACH ROW EXECUTE FUNCTION
            control.mark_private_record_removal('configuration_body','body_id','unused');
    CREATE TRIGGER remove_performance_first_record AFTER UPDATE OF record
        ON control.performance_samples FOR EACH ROW EXECUTE FUNCTION
        control.mark_private_record_removal('performance','sample_id','record');

    ALTER FUNCTION control.retention_candidates() RENAME TO
            retention_candidates_before_first_bounds;
    CREATE FUNCTION control.retention_candidates()
    RETURNS TABLE(kind text,record_key text,delete_by timestamptz,
        source_known boolean,removal_blocked boolean)
    LANGUAGE SQL STABLE SECURITY DEFINER SET search_path=pg_catalog,control AS $$
        WITH originals AS (SELECT * FROM control.retention_candidates_before_first_bounds()),
        expanded AS (
            SELECT * FROM originals
            UNION ALL SELECT 'task_input',p.task_id::text,
                control.record_retention_bound('task_input',p.task_id::text),
                control.record_retention_ref('task_input',p.task_id::text) IS NOT NULL,false
            FROM payload.work_tasks p WHERE p.input IS NULL
        ) SELECT c.kind,c.record_key,least(c.delete_by,b.first_bound),
            c.source_known OR b.first_bound IS NOT NULL,
            c.removal_blocked AND (b.first_bound IS NULL OR b.first_bound>clock_timestamp())
        FROM expanded c LEFT JOIN LATERAL (
            SELECT CASE WHEN c.kind IN ('registered_content','artifact','checkpoint') THEN NULL
                ELSE least(control.record_retention_bound(c.kind,c.record_key),
                    CASE WHEN c.kind='task_input' THEN
                        control.record_retention_bound('task_input',c.record_key||'/input')
                    WHEN c.kind='broker_action' THEN
                        control.record_retention_bound('broker_result',c.record_key) END) END AS
            first_bound
        ) b ON true
    $$;

    ALTER FUNCTION control.prove_retention_removal(text,text,timestamptz,bigint)
        RENAME TO prove_retention_removal_before_records;
    CREATE FUNCTION control.prove_retention_removal(k text,key text,expiry timestamptz,bytes bigint)
    RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE captured record; added integer; missing boolean; secondary text; part record;
    BEGIN
        IF k IN ('registered_content','artifact','checkpoint') THEN
            PERFORM control.prove_retention_removal_before_records(k,key,expiry,bytes);
            RETURN;
        END IF;
        IF k NOT IN ('work_request','task_input','worker_result','plan_body','broker_action',
            'work_attempt','validation','disclosure_decision','disclosure_send','disclosure_offer',
            'membership_event','membership_reason','command_result','safety_result','performance',
            'inbox','outbox','configuration_body','event_configuration','network_configuration')
            OR bytes<0 OR expiry IS NULL OR expiry>clock_timestamp() THEN
            RAISE EXCEPTION 'invalid_retention_removal';
        END IF;
        SELECT * INTO captured FROM control.recovery_retention_records
            WHERE record_kind=k AND record_id=control.record_retention_ref(k,key) FOR UPDATE;
        IF NOT FOUND THEN
            -- No prior first facts means no invented proof. Mandatory erasure
            -- still runs at hard quota using the permanent preallocated gap.
            IF EXISTS(SELECT 1 FROM control.recovery_retention_enrollment) THEN
                UPDATE control.retention_health SET capture_gap=true WHERE singleton;
            END IF;
            IF EXISTS(SELECT 1 FROM control.storage_usage WHERE singleton
                AND control_bytes+1024<=134217728) THEN
                PERFORM control.prove_retention_removal_before_records(k,key,expiry,bytes);
            ELSE
                UPDATE control.storage_usage SET payload_bytes=payload_bytes-bytes
                    WHERE singleton AND payload_bytes>=bytes;
                IF NOT FOUND THEN RAISE EXCEPTION 'retention_accounting_unavailable'; END IF;
            END IF;
            RETURN;
        END IF;
        IF captured.removal_progress IS NOT NULL THEN RETURN; END IF;
        IF captured.removal_admission_xid IS DISTINCT FROM pg_current_xact_id()::text THEN
            RAISE EXCEPTION 'record_removal_owner_required';
        END IF;
        missing:=captured.removal_intent_receipt IS NULL OR captured.completion IS NULL;
        IF k='task_input' AND EXISTS(SELECT 1 FROM control.work_tasks WHERE task_id::text=key
            AND input_received) THEN
            SELECT * INTO part FROM control.recovery_retention_records WHERE record_kind=k
                AND
            record_key_sha256=encode(sha256(convert_to(to_jsonb(key||'/input')::text,'UTF8')),'hex');
            missing:=missing OR NOT FOUND OR part.completion IS NULL;
        ELSIF k='broker_action' AND EXISTS(SELECT 1 FROM control.broker_actions
            WHERE action_id::text=key AND result_sha256 IS NOT NULL) THEN
            SELECT * INTO part FROM control.recovery_retention_records WHERE
            record_kind='broker_result'
                AND record_id::text=key;
            missing:=missing OR NOT FOUND OR part.completion IS NULL;
        END IF;
        UPDATE control.recovery_retention_records SET removal_progress=jsonb_build_object(
            'deleteBy',expiry,'removedAt',clock_timestamp(),'bytesRemoved',bytes),
            removal_completion_xid=pg_current_xact_id()::text,removal_gap=missing
            WHERE record_kind=k AND record_id=captured.record_id;
        IF missing THEN UPDATE control.retention_health SET capture_gap=true WHERE singleton; END
            IF;
        INSERT INTO control.retention_removals VALUES(k,key,expiry,clock_timestamp(),bytes)
            ON CONFLICT(kind,record_key) DO NOTHING;
        UPDATE control.storage_usage SET payload_bytes=payload_bytes-bytes
            WHERE singleton AND payload_bytes>=bytes;
        IF NOT FOUND THEN RAISE EXCEPTION 'retention_accounting_unavailable'; END IF;
    END $$;
    CREATE OR REPLACE FUNCTION control.cleanup_expired_payloads(batch_limit integer DEFAULT 64)
    RETURNS TABLE(kind text,record_key text,delete_by timestamptz,removed boolean)
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE candidate record; amount bigint; changed integer; inbox_row record;
    BEGIN
        IF batch_limit IS NULL OR batch_limit<1 OR batch_limit>64 THEN
            RAISE EXCEPTION 'invalid_cleanup_limit' USING ERRCODE='22023';
        END IF;
        PERFORM singleton FROM control.storage_usage FOR UPDATE;
        FOR candidate IN SELECT c.* FROM control.retention_candidates() c
            WHERE c.source_known AND NOT c.removal_blocked AND c.delete_by<=clock_timestamp()
                AND c.kind<>'artifact'
                AND (c.kind<>'registered_content' OR EXISTS(
                    SELECT 1 FROM payload.origin_contents p
                    WHERE p.artifact_id::text=c.record_key AND p.data IS NOT NULL))
            ORDER BY c.kind,c.record_key LIMIT batch_limit
        LOOP
            amount:=0; changed:=0;
            CASE candidate.kind
                WHEN 'registered_content' THEN
                SELECT octet_length(p.data)+control.retention_json_bytes(p.metadata) INTO amount
                    FROM payload.origin_contents p WHERE p.artifact_id::text=candidate.record_key;
                DELETE FROM payload.origin_contents p WHERE p.artifact_id::text=candidate.record_key
                    AND p.data IS NOT NULL;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'work_request' THEN
                SELECT control.retention_json_bytes(p.message) INTO amount FROM
                    payload.work_requests p WHERE p.requester_id::text|| '/'
                    ||p.request_id::text=candidate.record_key;
                DELETE FROM payload.work_requests p WHERE p.requester_id::text|| '/'
                    ||p.request_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                UPDATE control.work_requests AS request
                    SET delete_by=least(request.delete_by,candidate.delete_by)
                    WHERE request.requester_id::text||'/'||request.request_id::text
                        =candidate.record_key;
                WHEN 'task_input' THEN
                SELECT
            control.retention_json_bytes(p.input)+control.retention_json_bytes(p.contract)
                    +control.retention_json_bytes(p.provenance) INTO amount
                    FROM payload.work_tasks p WHERE p.task_id::text=candidate.record_key;
                DELETE FROM payload.work_tasks WHERE task_id::text=candidate.record_key;
                GET DIAGNOSTICS changed=ROW_COUNT;
                UPDATE control.work_tasks SET
                    input_delete_by=least(input_delete_by,candidate.delete_by)
                    WHERE task_id::text=candidate.record_key;
                WHEN 'worker_result' THEN
                SELECT octet_length(p.content) INTO amount FROM payload.worker_results p WHERE
                    p.task_id::text=candidate.record_key;
                DELETE FROM payload.worker_results p WHERE p.task_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'checkpoint' THEN
                SELECT octet_length(p.content) INTO amount FROM payload.worker_checkpoints p WHERE
                    p.checkpoint_id::text=candidate.record_key;
                DELETE FROM payload.worker_checkpoints p WHERE
                    p.checkpoint_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'broker_action' THEN
                SELECT control.retention_json_bytes(p.body)+control.retention_json_bytes(p.result)
                    INTO amount FROM payload.broker_actions p WHERE
                    p.action_id::text=candidate.record_key;
                DELETE FROM payload.broker_actions p WHERE p.action_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'plan_body' THEN
                SELECT control.retention_json_bytes(p.body) INTO amount FROM payload.plan_bodies p
                    WHERE p.attempt_id::text=candidate.record_key;
                DELETE FROM payload.plan_bodies p WHERE p.attempt_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'work_attempt' THEN
                SELECT
                    control.retention_json_bytes(p.message)+control.retention_json_bytes(p.contract)
                    INTO amount FROM payload.work_attempts p WHERE
                    p.action_id::text=candidate.record_key;
                DELETE FROM payload.work_attempts p WHERE p.action_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'validation' THEN
                -- Validation prepays its mutable record from fixed control
                -- quota. Removing its private SQL body cannot refund payload
                -- quota charged to unrelated retained content.
                amount:=0;
                DELETE FROM payload.result_validations p WHERE
                    p.validation_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'disclosure_decision' THEN
                SELECT control.retention_json_bytes(p.request) INTO amount FROM
                    payload.disclosure_decisions p WHERE p.disclosure_id::text=candidate.record_key;
                DELETE FROM payload.disclosure_decisions p WHERE
                    p.disclosure_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'disclosure_send' THEN
                SELECT
                    control.retention_json_bytes(p.body)+control.retention_json_bytes(p.decisions)
                    INTO amount FROM payload.disclosure_sends p WHERE
                    p.action_id::text=candidate.record_key;
                DELETE FROM payload.disclosure_sends p WHERE p.action_id::text=candidate.record_key
                    ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'disclosure_offer' THEN
                SELECT control.retention_json_bytes(p.offer) INTO amount FROM
                    payload.disclosure_offers p WHERE p.receipt_id::text=candidate.record_key;
                DELETE FROM payload.disclosure_offers p WHERE
                    p.receipt_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'membership_event' THEN
                SELECT control.retention_json_bytes(p.body) INTO amount FROM
                    payload.membership_change_events p WHERE p.event_id::text=candidate.record_key;
                DELETE FROM payload.membership_change_events p WHERE
                    p.event_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'command_result' THEN
                SELECT control.retention_json_bytes(p.body) INTO amount FROM payload.command_results
                    p WHERE p.result_id::text=candidate.record_key;
                DELETE FROM payload.command_results p WHERE p.result_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'safety_result' THEN
                SELECT control.retention_json_bytes(p.body) INTO amount FROM
                    payload.safety_command_results p WHERE p.result_id::text=candidate.record_key;
                DELETE FROM payload.safety_command_results p WHERE
                    p.result_id::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'membership_reason' THEN
                SELECT least(p.logical_bytes,control.retention_json_bytes(p.reason)) INTO amount
                    FROM payload.membership_reasons p WHERE p.agent_id::text|| '/'
                    ||p.revision::text=candidate.record_key;
                DELETE FROM payload.membership_reasons p WHERE p.agent_id::text|| '/'
                    ||p.revision::text=candidate.record_key ;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'performance' THEN
                amount:=0; -- Retained control accounting is conservatively not reclaimed.
                UPDATE control.performance_samples AS sample SET record=NULL,
                    delete_by=least(sample.delete_by,candidate.delete_by)
                    WHERE sample.sample_id::text=candidate.record_key AND sample.record IS NOT NULL;
                GET DIAGNOSTICS changed=ROW_COUNT;
                WHEN 'inbox','outbox' THEN
                SELECT control.retention_json_bytes(p.body) INTO amount
                    FROM payload.deliveries p WHERE p.id::text=candidate.record_key;
                INSERT INTO control.delivery_tombstones(delivery_id,message_kind,body_sha256,
                    network_id,sender_id,recipient_id,message_id,target_request_id,
                    target_task_agent_id,target_task_id)
                SELECT p.id,CASE WHEN i.channel='event' THEN 'event' ELSE p.body->>'kind' END,
                    coalesce(i.body_sha256,o.body_sha256),
                    control.retention_uuid(p.body->>'networkId'),
                    control.retention_uuid(p.body->>'senderAgentId'),
                    control.retention_uuid(p.body->>'recipientAgentId'),
                    control.retention_uuid(p.body->>'messageId'),
                    CASE WHEN p.body->>'kind'='work.withdraw'
                        THEN control.retention_uuid(p.body#>>'{payload,requestId}') END,
                    CASE WHEN p.body->>'kind'='task.cancel'
                        THEN control.retention_uuid(p.body#>>'{payload,taskRef,agentId}') END,
                    CASE WHEN p.body->>'kind'='task.cancel'
                        THEN control.retention_uuid(p.body#>>'{payload,taskRef,taskId}') END
                FROM payload.deliveries p LEFT JOIN control.inbox i ON i.receipt_id=p.id
                    LEFT JOIN control.outbox o ON o.intent_id=p.id
                WHERE p.id::text=candidate.record_key AND p.body IS NOT NULL
                    AND (EXISTS(SELECT 1 FROM control.recovery_retention_records r
                        WHERE r.record_kind IN ('inbox','outbox') AND r.record_id=p.id)
                    OR EXISTS(SELECT 1 FROM control.storage_usage WHERE singleton
                        AND control_bytes+1024<=134217728))
                ON CONFLICT(delivery_id) DO NOTHING;
                GET DIAGNOSTICS changed=ROW_COUNT;
                IF changed=1 AND NOT EXISTS(SELECT 1 FROM control.recovery_retention_records r
                    WHERE r.record_kind IN ('inbox','outbox')
                        AND r.record_id::text=candidate.record_key) THEN
                    UPDATE control.storage_usage SET control_bytes=control_bytes+1024
                        WHERE singleton AND control_bytes+1024<=134217728;
                    IF NOT FOUND THEN RAISE EXCEPTION 'retention_accounting_unavailable'
                        USING ERRCODE='54000'; END IF;
                END IF;
                -- Only finite event queue disposition is proven. Stop/outbox claims stay unchanged.
                FOR inbox_row IN UPDATE control.inbox SET state='processed',
                    disposition='expired_content'
                    WHERE receipt_id::text=candidate.record_key AND channel='event'
                        AND state='pending' RETURNING principal_id
                LOOP
                    UPDATE control.delivery_usage SET inbox=inbox-1 WHERE singleton AND inbox>0;
                    IF NOT FOUND THEN RAISE EXCEPTION 'retention_queue_accounting_unavailable' ; END
                        IF;
                    UPDATE control.delivery_publishers SET inbox=inbox-1
                        WHERE principal_id=inbox_row.principal_id AND inbox>0;
                    IF NOT FOUND THEN RAISE EXCEPTION 'retention_queue_accounting_unavailable' ; END
                        IF;
                END LOOP;
                UPDATE payload.deliveries SET body=NULL WHERE id::text=candidate.record_key
                    AND body IS NOT NULL;
                GET DIAGNOSTICS changed=ROW_COUNT;
                ELSE CONTINUE;
            END CASE;
            IF changed=1 THEN
                PERFORM control.prove_retention_removal(candidate.kind,candidate.record_key,
                    candidate.delete_by,coalesce(amount,0));
                kind:=candidate.kind; record_key:=candidate.record_key;
                delete_by:=candidate.delete_by; removed:=true; RETURN NEXT;
            END IF;
        END LOOP;
    END $$;
    REVOKE ALL ON FUNCTION control.cleanup_expired_payloads(integer) FROM PUBLIC;


    CREATE OR REPLACE FUNCTION control.complete_retention_record() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE current_row record;
    BEGIN
        SELECT * INTO current_row FROM control.recovery_retention_records
            WHERE record_kind=NEW.record_kind AND record_id=NEW.record_id;
        IF current_row.admission_xid=pg_current_xact_id()::text THEN
            IF current_row.record_kind NOT IN ('observation','broker_result') AND
                (current_row.record_kind<>'task_input' OR current_row.record_key_sha256=
encode(sha256(convert_to(to_jsonb(current_row.record_id::text)::text,'UTF8')),'hex'))
                AND current_row.removal_intent_receipt IS NULL THEN
                RAISE EXCEPTION 'record_removal_intent_required';
            END IF;
            IF current_row.completion IS NULL OR current_row.completion_xid IS DISTINCT FROM
                current_row.admission_xid THEN
                RAISE EXCEPTION 'first_retention_completion_required';
            END IF;
            IF current_row.record_kind='configuration_body' AND NOT EXISTS(
                SELECT 1 FROM control.configuration_retention r JOIN
                payload.definition_bodies b USING(body_id)
                WHERE r.body_id=current_row.record_id
                    AND r.collected_at=(current_row.bound_plan->>'collectedAt')::timestamptz
                    AND r.original_delete_by=
                        (current_row.bound_plan->>'originalDeleteBy')::timestamptz
                    AND r.effective_delete_by<=
                        (current_row.completion->>'effectiveDeleteBy')::timestamptz)
            THEN RAISE EXCEPTION 'first_retention_body_required'; END IF;
        ELSIF current_row.completion_xid=pg_current_xact_id()::text THEN
            RAISE EXCEPTION 'first_retention_admission_required';
        END IF;
        RETURN NULL;
    END $$;
    REVOKE ALL ON FUNCTION control.pin_record_removal_progress(),control.complete_record_removal(),
        control.record_retention_ref(text,text),control.record_retention_bound(text,text),
        control.admit_record_removal(text,text),control.mark_private_record_removal(),
        control.mark_delivery_record_removal(),control.mark_configuration_record_removal(),
        control.retention_candidates(),control.retention_candidates_before_first_bounds(),
        control.prove_retention_removal(text,text,timestamptz,bigint),
        control.prove_retention_removal_before_records(text,text,timestamptz,bigint) FROM PUBLIC;
    """)


def downgrade() -> None:
    """Preserve actual removal observations and immutable pending proof."""
    raise RuntimeError("service_schema_downgrade_not_supported")
