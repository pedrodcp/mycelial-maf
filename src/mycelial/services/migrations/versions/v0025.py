"""Approve bounded expiry-only payload removal without broad runtime deletion rights."""

from alembic import op

revision = "0025_expiry_cleanup"
down_revision = "0024_retention"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Pin original history ceilings and expose only fixed, expiry-verifying maintenance."""
    op.execute("""
    CREATE TABLE control.retention_removals (
        kind varchar(64) NOT NULL, record_key varchar(256) NOT NULL,
        delete_by timestamptz NOT NULL, removed_at timestamptz NOT NULL,
        payload_bytes_reclaimed bigint NOT NULL CHECK(payload_bytes_reclaimed>=0),
        PRIMARY KEY(kind,record_key)
    );
    CREATE TABLE control.delivery_tombstones (
        delivery_id uuid PRIMARY KEY REFERENCES payload.deliveries(id),
        message_kind varchar(32) NOT NULL,
        body_sha256 varchar(64) NOT NULL,
        network_id uuid, sender_id uuid, recipient_id uuid, message_id uuid,
        target_request_id uuid, target_task_agent_id uuid, target_task_id uuid,
        redacted_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    ALTER TABLE control.commands ADD COLUMN history_delete_by timestamptz;
    ALTER TABLE control.disclosure_decisions ADD COLUMN history_delete_by timestamptz;
    ALTER TABLE control.disclosure_offers ADD COLUMN received_at timestamptz;
    ALTER TABLE control.disclosure_offers ADD COLUMN history_delete_by timestamptz;
    ALTER TABLE control.disclosure_sends ADD COLUMN created_at timestamptz;
    ALTER TABLE control.disclosure_sends ADD COLUMN history_delete_by timestamptz;
    ALTER TABLE control.membership_change_events ADD COLUMN recorded_at timestamptz;
    ALTER TABLE control.membership_change_events ADD COLUMN history_delete_by timestamptz;
    ALTER TABLE control.work_attempts ADD COLUMN created_at timestamptz;
    ALTER TABLE control.work_attempts ADD COLUMN history_delete_by timestamptz;
    ALTER TABLE control.inbox ADD COLUMN history_delete_by timestamptz;
    ALTER TABLE control.inbox ADD COLUMN disposition varchar(32)
        CHECK(disposition IN ('expired_content'));
    ALTER TABLE control.outbox ADD COLUMN history_delete_by timestamptz;
    ALTER TABLE payload.membership_reasons ADD COLUMN recorded_at timestamptz;
    ALTER TABLE payload.membership_reasons ADD COLUMN history_delete_by timestamptz;
    ALTER TABLE control.retention_bindings ADD COLUMN first_collected_at timestamptz;
    ALTER TABLE control.retention_bindings ADD COLUMN content_role varchar(16)
        CHECK(content_role IN ('input','result'));
    ALTER TABLE control.plan_runs ADD COLUMN created_at timestamptz;

    CREATE FUNCTION control.pin_journal_role() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE expected_role text; seconds integer;
    BEGIN
        expected_role:=CASE NEW.kind WHEN 'broker_action' THEN 'input'
            WHEN 'broker_result' THEN 'result' WHEN 'plan_body' THEN 'input' END;
        IF TG_OP='UPDATE' THEN
            NEW.first_collected_at:=OLD.first_collected_at;
            NEW.content_role:=OLD.content_role;
            NEW.delete_by:=least(OLD.delete_by,NEW.delete_by);
        END IF;
        IF NEW.first_collected_at IS NULL OR expected_role IS NULL
            OR NEW.content_role IS DISTINCT FROM expected_role THEN
            NEW.first_collected_at:=NULL;
            NEW.content_role:=NULL;
            RETURN NEW;
        END IF;
        NEW.first_collected_at:=least(NEW.first_collected_at,clock_timestamp());
        SELECT CASE expected_role WHEN 'input' THEN input_seconds ELSE result_seconds END
            INTO seconds FROM control.retention_policy WHERE singleton;
        NEW.delete_by:=least(NEW.delete_by,
            NEW.first_collected_at+seconds*interval '1 second');
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.pin_journal_role() FROM PUBLIC;
    CREATE TRIGGER pin_role BEFORE INSERT OR UPDATE ON control.retention_bindings
        FOR EACH ROW EXECUTE FUNCTION control.pin_journal_role();

    CREATE FUNCTION control.retention_history_bound(collected timestamptz)
    RETURNS timestamptz LANGUAGE SQL STABLE SET search_path=pg_catalog,control AS $$
        SELECT CASE WHEN collected IS NULL THEN NULL
            ELSE collected+history_seconds*interval '1 second' END
        FROM control.retention_policy WHERE singleton
    $$;
    REVOKE ALL ON FUNCTION control.retention_history_bound(timestamptz) FROM PUBLIC;

    CREATE FUNCTION control.retention_sources_bound(ids uuid[]) RETURNS timestamptz
    LANGUAGE SQL STABLE SET search_path=pg_catalog,control AS $$
        SELECT CASE WHEN ids IS NULL OR cardinality(ids)>64 THEN NULL
            WHEN cardinality(ids)=0 THEN 'infinity'::timestamptz
            WHEN count(*)=count(control.retention_bound(x.id))
            THEN min(control.retention_bound(x.id)) ELSE NULL END
        FROM unnest(ids) AS x(id)
    $$;
    REVOKE ALL ON FUNCTION control.retention_sources_bound(uuid[]) FROM PUBLIC;

    CREATE FUNCTION control.retention_journal_bound(journal_kind text,journal_key text)
    RETURNS timestamptz LANGUAGE SQL STABLE SET search_path=pg_catalog,control AS $$
        SELECT CASE WHEN b.first_collected_at IS NULL OR b.content_role IS DISTINCT FROM
            CASE b.kind WHEN 'broker_action' THEN 'input' WHEN 'broker_result' THEN 'result'
                WHEN 'plan_body' THEN 'input' END
            OR control.retention_sources_bound(b.content_ids) IS NULL THEN NULL
            ELSE least(b.delete_by,control.retention_sources_bound(b.content_ids),
                b.first_collected_at+(CASE b.content_role WHEN 'input' THEN p.input_seconds
                    ELSE p.result_seconds END)*interval '1 second') END
        FROM control.retention_bindings b CROSS JOIN control.retention_policy p
        WHERE b.kind=journal_kind AND b.record_key=journal_key AND p.singleton
    $$;
    REVOKE ALL ON FUNCTION control.retention_journal_bound(text,text) FROM PUBLIC;

    CREATE FUNCTION control.clamp_history_insert() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE collected timestamptz;
    BEGIN
        CASE TG_TABLE_SCHEMA||'.'||TG_TABLE_NAME
        WHEN 'control.commands' THEN collected:=NEW.recorded_at;
        WHEN 'control.disclosure_decisions' THEN collected:=NEW.created_at;
        WHEN 'control.disclosure_offers' THEN collected:=NEW.received_at;
        WHEN 'control.disclosure_sends' THEN collected:=NEW.created_at;
        WHEN 'control.membership_change_events' THEN collected:=NEW.recorded_at;
        WHEN 'control.work_attempts' THEN collected:=NEW.created_at;
        WHEN 'control.inbox' THEN collected:=coalesce(
            NEW.receipt->>'receivedAt',NEW.receipt->>'recordedAt')::timestamptz;
        WHEN 'control.outbox' THEN collected:=NEW.collected_at;
        WHEN 'payload.membership_reasons' THEN collected:=NEW.recorded_at;
        ELSE RAISE EXCEPTION 'unsupported_retention_source';
        END CASE;
        IF collected IS NULL OR NEW.history_delete_by IS NULL THEN
            NEW.history_delete_by:=NULL;
        ELSE
            NEW.history_delete_by:=least(NEW.history_delete_by,
                control.retention_history_bound(least(collected,clock_timestamp())));
        END IF;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.clamp_history_insert() FROM PUBLIC;
    CREATE TRIGGER pin_history BEFORE INSERT ON control.commands
        FOR EACH ROW EXECUTE FUNCTION control.clamp_history_insert();
    CREATE TRIGGER pin_history BEFORE INSERT ON control.disclosure_decisions
        FOR EACH ROW EXECUTE FUNCTION control.clamp_history_insert();
    CREATE TRIGGER pin_history BEFORE INSERT ON control.disclosure_offers
        FOR EACH ROW EXECUTE FUNCTION control.clamp_history_insert();
    CREATE TRIGGER pin_history BEFORE INSERT ON control.disclosure_sends
        FOR EACH ROW EXECUTE FUNCTION control.clamp_history_insert();
    CREATE TRIGGER pin_history BEFORE INSERT ON control.membership_change_events
        FOR EACH ROW EXECUTE FUNCTION control.clamp_history_insert();
    CREATE TRIGGER pin_history BEFORE INSERT ON control.work_attempts
        FOR EACH ROW EXECUTE FUNCTION control.clamp_history_insert();
    CREATE TRIGGER pin_history BEFORE INSERT ON control.inbox
        FOR EACH ROW EXECUTE FUNCTION control.clamp_history_insert();
    CREATE TRIGGER pin_history BEFORE INSERT ON control.outbox
        FOR EACH ROW EXECUTE FUNCTION control.clamp_history_insert();
    CREATE TRIGGER pin_history BEFORE INSERT ON payload.membership_reasons
        FOR EACH ROW EXECUTE FUNCTION control.clamp_history_insert();

    CREATE FUNCTION control.pin_retained_class() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        NEW.delete_by:=least(NEW.delete_by,NEW.collected_at+
            (SELECT CASE NEW.content_class WHEN 'input' THEN input_seconds
                WHEN 'result' THEN result_seconds ELSE knowledge_seconds END
                FROM control.retention_policy WHERE singleton)*interval '1 second');
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.pin_retained_class() FROM PUBLIC;
    CREATE TRIGGER pin_original_class BEFORE INSERT ON control.retained_contents
        FOR EACH ROW EXECUTE FUNCTION control.pin_retained_class();

    CREATE FUNCTION control.preserve_history_pin() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        -- A previously unknown binding is never manufactured during an update.
        IF OLD.history_delete_by IS NULL THEN NEW.history_delete_by:=NULL;
        ELSE NEW.history_delete_by:=least(OLD.history_delete_by,NEW.history_delete_by); END IF;
        CASE TG_TABLE_NAME
        WHEN 'commands' THEN NEW.recorded_at:=OLD.recorded_at;
        WHEN 'disclosure_decisions' THEN NEW.created_at:=OLD.created_at;
        WHEN 'disclosure_offers' THEN NEW.received_at:=OLD.received_at;
        WHEN 'disclosure_sends' THEN NEW.created_at:=OLD.created_at;
        WHEN 'membership_change_events' THEN NEW.recorded_at:=OLD.recorded_at;
        WHEN 'work_attempts' THEN NEW.created_at:=OLD.created_at;
        WHEN 'outbox' THEN NEW.collected_at:=OLD.collected_at;
        ELSE NULL;
        END CASE;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.preserve_history_pin() FROM PUBLIC;
    CREATE TRIGGER retain_first_history BEFORE UPDATE ON control.commands
        FOR EACH ROW EXECUTE FUNCTION control.preserve_history_pin();
    CREATE TRIGGER retain_first_history BEFORE UPDATE ON control.disclosure_decisions
        FOR EACH ROW EXECUTE FUNCTION control.preserve_history_pin();
    CREATE TRIGGER retain_first_history BEFORE UPDATE ON control.disclosure_offers
        FOR EACH ROW EXECUTE FUNCTION control.preserve_history_pin();
    CREATE TRIGGER retain_first_history BEFORE UPDATE ON control.disclosure_sends
        FOR EACH ROW EXECUTE FUNCTION control.preserve_history_pin();
    CREATE TRIGGER retain_first_history BEFORE UPDATE ON control.membership_change_events
        FOR EACH ROW EXECUTE FUNCTION control.preserve_history_pin();
    CREATE TRIGGER retain_first_history BEFORE UPDATE ON control.work_attempts
        FOR EACH ROW EXECUTE FUNCTION control.preserve_history_pin();
    CREATE TRIGGER retain_first_history BEFORE UPDATE ON control.inbox
        FOR EACH ROW EXECUTE FUNCTION control.preserve_history_pin();
    CREATE TRIGGER retain_first_history BEFORE UPDATE ON control.outbox
        FOR EACH ROW EXECUTE FUNCTION control.preserve_history_pin();

    CREATE FUNCTION control.retention_json_bytes(value jsonb,depth integer DEFAULT 0)
    RETURNS bigint LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,control AS $$
    DECLARE part record; n bigint:=0; count_items integer:=0;
    BEGIN
        IF value IS NULL OR depth>=32 THEN RETURN 0; END IF;
        CASE jsonb_typeof(value)
        WHEN 'number' THEN RETURN 1;
        WHEN 'string' THEN RETURN octet_length(value::text);
        WHEN 'boolean' THEN RETURN octet_length(value::text);
        WHEN 'null' THEN RETURN 4;
        WHEN 'array' THEN
            n:=2;
            FOR part IN SELECT x FROM jsonb_array_elements(value) x LOOP
                n:=n+control.retention_json_bytes(part.x,depth+1)+1;
                count_items:=count_items+1;
            END LOOP;
        WHEN 'object' THEN
            n:=2;
            FOR part IN SELECT key,x FROM jsonb_each(value) e(key,x) LOOP
                n:=n+octet_length(to_jsonb(part.key)::text)+2
                    +control.retention_json_bytes(part.x,depth+1);
                count_items:=count_items+1;
            END LOOP;
        ELSE RETURN 0;
        END CASE;
        RETURN n-CASE WHEN count_items>0 THEN 1 ELSE 0 END;
    END $$;
    REVOKE ALL ON FUNCTION control.retention_json_bytes(jsonb,integer) FROM PUBLIC;

    CREATE FUNCTION control.prove_retention_removal(k text,key text,expiry timestamptz,bytes bigint)
    RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE added integer;
    BEGIN
        IF bytes<0 OR expiry IS NULL OR expiry>clock_timestamp() THEN
            RAISE EXCEPTION 'invalid_retention_removal' USING ERRCODE='22023';
        END IF;
        INSERT INTO control.retention_removals VALUES(k,key,expiry,clock_timestamp(),bytes)
            ON CONFLICT(kind,record_key) DO NOTHING;
        GET DIAGNOSTICS added=ROW_COUNT;
        IF added=1 THEN
            UPDATE control.storage_usage SET control_bytes=control_bytes+1024,
                payload_bytes=payload_bytes-bytes
            WHERE singleton AND control_bytes+1024<=134217728 AND payload_bytes>=bytes;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'retention_accounting_unavailable' USING ERRCODE='54000';
            END IF;
        END IF;
    END $$;
    REVOKE ALL ON FUNCTION control.prove_retention_removal(text,text,timestamptz,bigint)
        FROM PUBLIC;
    """)
    op.execute("""
    CREATE FUNCTION control.retention_uuid(value text) RETURNS uuid
    LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog AS $$
    BEGIN RETURN value::uuid;
    EXCEPTION WHEN invalid_text_representation THEN RETURN NULL;
    END $$;
    REVOKE ALL ON FUNCTION control.retention_uuid(text) FROM PUBLIC;

    CREATE TABLE payload.quarantined_control_reasons (
        task_id uuid PRIMARY KEY REFERENCES control.work_tasks,
        reason jsonb NOT NULL, original_clock timestamptz, original_bound timestamptz
    );
    INSERT INTO payload.quarantined_control_reasons(task_id,reason)
        SELECT task_id,record#>'{cancellation,reason}' FROM control.work_tasks
        WHERE record#>>'{cancellation,reason}' IS NOT NULL AND
            record#>>'{cancellation,reason}' NOT IN ('owner_cancelled','requester_cancelled',
                'goal_cancelled','security_restricted','input_missing','deadline_elapsed',
                'content_expired','legacy_cancelled');
    UPDATE control.storage_usage SET payload_bytes=payload_bytes+
        coalesce((SELECT sum(octet_length(reason::text))
            FROM payload.quarantined_control_reasons),0),
        control_bytes=control_bytes+
            (SELECT count(*)*1024 FROM payload.quarantined_control_reasons) WHERE singleton;
    INSERT INTO control.retention_quarantine(kind,record_key,reason)
        SELECT 'cancellation_reason',task_id::text,'original_expiry_unknown'
            FROM payload.quarantined_control_reasons;
    UPDATE control.work_tasks t SET record=jsonb_set(jsonb_set(record,
        '{cancellation,reason}','"legacy_cancelled"'::jsonb),'{revision}',
        to_jsonb((record->>'revision')::bigint+1))
        WHERE EXISTS(SELECT 1 FROM payload.quarantined_control_reasons q WHERE q.task_id=t.task_id);

    CREATE FUNCTION control.retention_timestamp(value text) RETURNS timestamptz
    LANGUAGE plpgsql STABLE SET search_path=pg_catalog AS $$
    BEGIN RETURN value::timestamptz;
    EXCEPTION WHEN invalid_datetime_format OR datetime_field_overflow THEN RETURN NULL;
    END $$;
    REVOKE ALL ON FUNCTION control.retention_timestamp(text) FROM PUBLIC;

    CREATE FUNCTION control.retention_ref_bound(refs jsonb) RETURNS timestamptz
    LANGUAGE plpgsql STABLE SET search_path=pg_catalog,control AS $$
    DECLARE ref jsonb; bound timestamptz; result timestamptz:='infinity'; count_refs integer:=0;
    BEGIN
        IF jsonb_typeof(refs) IS DISTINCT FROM 'array' THEN RETURN NULL; END IF;
        FOR ref IN SELECT value FROM jsonb_array_elements(refs) LOOP
            count_refs:=count_refs+1;
            IF count_refs>64 OR ref->>'ownerAgentId' IS DISTINCT FROM
                (SELECT instance_id::text FROM control.instance WHERE singleton)
            THEN RETURN NULL; END IF;
            bound:=control.retention_bound((ref->>'artifactId')::uuid);
            IF bound IS NULL THEN RETURN NULL; END IF;
            result:=least(result,bound);
        END LOOP;
        RETURN result;
    EXCEPTION WHEN invalid_text_representation THEN RETURN NULL;
    END $$;
    REVOKE ALL ON FUNCTION control.retention_ref_bound(jsonb) FROM PUBLIC;

    -- This bounded metadata query runs frequently on the component profile.
    -- Compiling its many provenance branches adds no useful work for small
    -- batches and can exhaust PostgreSQL memory during overlapping previews.
    -- Keep the optimizer setting local; never weaken deadlines or resource caps.
    CREATE FUNCTION control.retention_candidates()
    RETURNS TABLE(kind text,record_key text,delete_by timestamptz,
        source_known boolean,removal_blocked boolean)
    LANGUAGE SQL STABLE SECURITY DEFINER SET search_path=pg_catalog,control SET jit=off AS $$
        WITH candidates AS (
            SELECT 'registered_content' ::text AS kind,p.artifact_id::text AS
                record_key,control.retention_bound(p.artifact_id) AS
                delete_by,(control.retention_bound(p.artifact_id) IS NOT NULL) AS source_known,false
                AS removal_blocked FROM payload.origin_contents p WHERE true
            UNION ALL
            SELECT 'artifact' ::text AS kind,a.artifact_id::text AS record_key,CASE WHEN a.state IN
                ( 'receiving' , 'failed' ) THEN least(a.delete_by,a.due_by) ELSE
                control.retention_bound(a.artifact_id) END AS delete_by,(CASE WHEN a.state IN (
                'receiving' , 'failed' ) THEN a.delete_by IS NOT NULL AND a.due_by IS NOT NULL ELSE
                control.retention_bound(a.artifact_id) IS NOT NULL END) AS source_known,false AS
                removal_blocked FROM control.artifacts a WHERE a.reserved_bytes>0 OR EXISTS(SELECT 1
                FROM payload.artifacts p WHERE p.artifact_id=a.artifact_id)
            UNION ALL
            SELECT 'work_request' ::text AS kind,p.requester_id::text|| '/'
                ||p.request_id::text::text AS
                record_key,least(c.delete_by,c.received_at+r.input_seconds*interval '1 second' ) AS
                delete_by,(c.received_at IS NOT NULL AND c.delete_by IS NOT NULL) AS
                source_known,false AS removal_blocked FROM payload.work_requests p JOIN
                control.work_requests c USING(requester_id,request_id) CROSS JOIN
                control.retention_policy r WHERE true
            UNION ALL
            SELECT 'task_input' ::text AS kind,p.task_id::text AS
                record_key,least(c.input_delete_by,c.input_collected_at+r.input_seconds*interval
                '1 second' ) AS delete_by,(c.input_received AND c.input_collected_at IS NOT NULL AND
                c.input_delete_by IS NOT NULL) AS source_known,false AS removal_blocked FROM
                payload.work_tasks p JOIN control.work_tasks c USING(task_id) CROSS JOIN
                control.retention_policy r WHERE p.input IS NOT NULL
            UNION ALL
            SELECT 'worker_result' ::text AS kind,p.task_id::text AS
                record_key,least(c.delete_by,c.created_at+r.result_seconds*interval '1 second'
                ,t.input_delete_by,t.input_collected_at+r.input_seconds*interval '1 second'
                ,control.retention_sources_bound(c.source_ids)) AS delete_by,(c.delete_by IS NOT
                NULL AND c.created_at IS NOT NULL AND t.input_collected_at IS NOT NULL AND
                t.input_delete_by IS NOT NULL AND control.retention_sources_bound(c.source_ids) IS
                NOT NULL) AS source_known,false AS removal_blocked FROM payload.worker_results p
                JOIN control.worker_result_retention c USING(task_id) JOIN control.work_tasks t
                USING(task_id) CROSS JOIN control.retention_policy r WHERE true
            UNION ALL
            SELECT 'checkpoint' ::text AS kind,p.checkpoint_id::text AS
                record_key,least(c.delete_by,control.retention_timestamp(c.record->> 'createdAt'
                )+r.knowledge_seconds*interval '1 second'
                ,t.input_delete_by,t.input_collected_at+r.input_seconds*interval '1 second'
                ,control.retention_sources_bound(c.source_ids)) AS delete_by,(c.delete_by IS NOT
                NULL AND control.retention_timestamp(c.record->> 'createdAt' ) IS NOT NULL AND
                t.input_collected_at IS NOT NULL AND t.input_delete_by IS NOT NULL AND
                control.retention_sources_bound(c.source_ids) IS NOT NULL) AS source_known,false AS
                removal_blocked FROM payload.worker_checkpoints p JOIN control.worker_checkpoints c
                USING(checkpoint_id) JOIN control.work_tasks t USING(task_id) CROSS JOIN
                control.retention_policy r WHERE true
            UNION ALL
            SELECT 'plan_body' ::text AS kind,p.attempt_id::text AS
                record_key,control.retention_journal_bound('plan_body',p.attempt_id::text) AS
                delete_by,(control.retention_journal_bound('plan_body',p.attempt_id::text)
                IS NOT NULL) AS source_known,false AS
                removal_blocked FROM payload.plan_bodies p LEFT JOIN control.retention_bindings b ON
                b.kind= 'plan_body' AND b.record_key=p.attempt_id::text WHERE true
            UNION ALL
            SELECT 'broker_action' ::text AS kind,p.action_id::text AS
                record_key,least(control.retention_journal_bound( 'broker_action'
                    ,p.action_id::text),(SELECT
                control.retention_journal_bound('broker_result',p.action_id::text) FROM
                control.retention_bindings rb WHERE rb.kind= 'broker_result' AND
                rb.record_key=p.action_id::text)) AS delete_by,
                (control.retention_journal_bound('broker_action',p.action_id::text) IS NOT NULL
                AND (p.result IS NULL OR
                EXISTS(SELECT 1 FROM control.retention_bindings rb WHERE rb.kind= 'broker_result'
                AND rb.record_key=p.action_id::text AND
                control.retention_journal_bound('broker_result',p.action_id::text)
                IS NOT NULL))) AS source_known,false
                AS removal_blocked FROM payload.broker_actions p LEFT JOIN
                control.retention_bindings b ON b.kind= 'broker_action' AND
                b.record_key=p.action_id::text WHERE true
            UNION ALL
            SELECT 'work_attempt' ::text AS kind,p.action_id::text AS
                record_key,least(c.history_delete_by,control.retention_history_bound(c.created_at),control.retention_bound(w.artifact_id))
                AS delete_by,(c.history_delete_by IS NOT NULL AND c.created_at IS NOT NULL AND
                control.retention_bound(w.artifact_id) IS NOT NULL) AS source_known,false AS
                removal_blocked FROM payload.work_attempts p JOIN control.work_attempts c
                USING(action_id) LEFT JOIN control.work_searches w USING(goal_id,operation_id) WHERE
                true
            UNION ALL
            SELECT 'validation' ::text AS kind,p.validation_id::text AS
                record_key,least(control.retention_timestamp(p.record#>>
                '{binding,evidenceDeleteBy}'
                ),control.retention_ref_bound(jsonb_build_array(p.record#> '{binding,result}' ) ||
                (p.record#> '{binding,evidence}' ))) AS
                delete_by,(control.retention_timestamp(p.record#>> '{binding,evidenceDeleteBy}' ) IS
                NOT NULL AND control.retention_ref_bound(jsonb_build_array(p.record#>
                '{binding,result}' ) || (p.record#> '{binding,evidence}' )) IS NOT NULL) AS
                source_known,false AS removal_blocked FROM payload.result_validations p WHERE true
            UNION ALL
            SELECT 'disclosure_decision' ::text AS kind,p.disclosure_id::text AS
                record_key,least(c.history_delete_by,control.retention_history_bound(c.created_at),c.expires_at,control.retention_bound(c.origin_artifact_id))
                AS delete_by,(c.history_delete_by IS NOT NULL AND c.created_at IS NOT NULL AND
                c.expires_at IS NOT NULL AND control.retention_bound(c.origin_artifact_id) IS NOT
                NULL) AS source_known,false AS removal_blocked FROM payload.disclosure_decisions p
                JOIN control.disclosure_decisions c USING(disclosure_id) WHERE true
            UNION ALL
            SELECT 'disclosure_send' ::text AS kind,p.action_id::text AS
                record_key,least(c.history_delete_by,control.retention_history_bound(c.created_at),control.retention_bound(c.artifact_id))
                AS delete_by,(c.history_delete_by IS NOT NULL AND c.created_at IS NOT NULL AND
                control.retention_bound(c.artifact_id) IS NOT NULL) AS source_known,false AS
                removal_blocked FROM payload.disclosure_sends p JOIN control.disclosure_sends c
                USING(action_id) WHERE true
            UNION ALL
            SELECT 'disclosure_offer' ::text AS kind,p.receipt_id::text AS
                record_key,least(c.history_delete_by,control.retention_history_bound(c.received_at),c.expires_at,control.retention_timestamp(p.offer#>>
                '{binding,deleteBy}' )) AS delete_by,(c.history_delete_by IS NOT NULL AND
                c.received_at IS NOT NULL AND c.expires_at IS NOT NULL AND
                control.retention_timestamp(p.offer#>> '{binding,deleteBy}' ) IS NOT NULL) AS
                source_known,false AS removal_blocked FROM payload.disclosure_offers p JOIN
                control.disclosure_offers c USING(receipt_id) WHERE true
            UNION ALL
            SELECT 'membership_event' ::text AS kind,p.event_id::text AS
                record_key,least(c.history_delete_by,control.retention_history_bound(c.recorded_at),NULL::timestamptz)
                AS delete_by,(c.history_delete_by IS NOT NULL AND c.recorded_at IS NOT NULL AND
                true) AS source_known,false AS removal_blocked FROM payload.membership_change_events
                p JOIN control.membership_change_events c USING(event_id) WHERE true
            UNION ALL
            SELECT 'membership_reason' ::text AS kind,p.agent_id::text|| '/'
                ||p.revision::text::text AS
                record_key,least(p.history_delete_by,control.retention_history_bound(p.recorded_at))
                AS delete_by,(p.history_delete_by IS NOT NULL AND p.recorded_at IS NOT NULL) AS
                source_known,false AS removal_blocked FROM payload.membership_reasons p WHERE true
            UNION ALL
            SELECT 'command_result' ::text AS kind,p.result_id::text AS
                record_key,least(c.history_delete_by,control.retention_history_bound(c.recorded_at))
                AS delete_by,(c.history_delete_by IS NOT NULL AND c.recorded_at IS NOT NULL) AS
                source_known,false AS removal_blocked FROM payload.command_results p JOIN
                control.commands c USING(result_id) WHERE true
            UNION ALL
            SELECT 'safety_result' ::text AS kind,p.result_id::text AS
                record_key,least(c.history_delete_by,control.retention_history_bound(c.recorded_at))
                AS delete_by,(c.history_delete_by IS NOT NULL AND c.recorded_at IS NOT NULL) AS
                source_known,false AS removal_blocked FROM payload.safety_command_results p JOIN
                control.commands c USING(result_id) WHERE true
            UNION ALL
            SELECT 'performance' ::text AS kind,p.sample_id::text AS
                record_key,least(p.delete_by,control.retention_history_bound(control.retention_timestamp(coalesce(p.record->>
                'settledAt' ,p.record->> 'requestedAt' )))) AS delete_by,(p.delete_by IS NOT NULL
                AND control.retention_timestamp(coalesce(p.record->> 'settledAt' ,p.record->>
                'requestedAt' )) IS NOT NULL) AS source_known,false AS removal_blocked FROM
                control.performance_samples p WHERE p.record IS NOT NULL
            UNION ALL
            SELECT 'inbox' ::text,p.id::text,
                least(c.history_delete_by,control.retention_history_bound(
                    control.retention_timestamp(coalesce(c.receipt->>'receivedAt',
                        c.receipt->>'recordedAt'))),
                    CASE p.body->>'kind'
                    WHEN 'work.request' THEN (SELECT least(r.delete_by,
                        r.received_at+policy.input_seconds*interval '1 second')
                        FROM control.work_requests r CROSS JOIN control.retention_policy policy
                        WHERE r.requester_id::text=p.body->>'senderAgentId'
                            AND r.request_id::text=p.body#>>'{payload,requestId}')
                    WHEN 'task.input' THEN (SELECT least(t.input_delete_by,
                        t.input_collected_at+policy.input_seconds*interval '1 second')
                        FROM control.work_tasks t CROSS JOIN control.retention_policy policy
                        WHERE t.task_id::text=p.body#>>'{payload,taskRef,taskId}')
                    ELSE NULL END),
                c.history_delete_by IS NOT NULL AND control.retention_timestamp(coalesce(
                    c.receipt->>'receivedAt',c.receipt->>'recordedAt')) IS NOT NULL
                    AND CASE p.body->>'kind'
                    WHEN 'work.request' THEN EXISTS(SELECT 1 FROM control.work_requests r
                        WHERE r.requester_id::text=p.body->>'senderAgentId'
                            AND r.request_id::text=p.body#>>'{payload,requestId}')
                    WHEN 'task.input' THEN EXISTS(SELECT 1 FROM control.work_tasks t
                        WHERE t.task_id::text=p.body#>>'{payload,taskRef,taskId}'
                            AND t.input_delete_by IS NOT NULL AND t.input_collected_at IS NOT NULL)
                    ELSE true END,false
                FROM payload.deliveries p JOIN control.inbox c ON c.receipt_id=p.id
                WHERE p.body IS NOT NULL
            UNION ALL
            SELECT 'outbox' ::text AS kind,p.id::text AS
                record_key,least(c.history_delete_by,control.retention_history_bound(c.collected_at))
                AS delete_by,(c.history_delete_by IS NOT NULL AND c.collected_at IS NOT NULL) AS
                source_known,false AS removal_blocked FROM payload.deliveries p JOIN control.outbox
                c ON c.intent_id=p.id WHERE p.body IS NOT NULL
            UNION ALL SELECT q.kind,q.record_key,NULL::timestamptz,false,true
                FROM control.retention_quarantine q
        ) SELECT c.kind,c.record_key,min(c.delete_by),bool_and(c.source_known),
            bool_or(c.removal_blocked) OR NOT bool_and(c.source_known)
            OR EXISTS(SELECT 1 FROM control.retention_quarantine q WHERE
                q.kind=CASE c.kind WHEN 'checkpoint' THEN 'worker_checkpoints'
                    WHEN 'worker_result' THEN 'worker_results' ELSE c.kind END
                AND q.record_key=c.record_key)
        FROM candidates c GROUP BY c.kind,c.record_key
    $$;
    REVOKE ALL ON FUNCTION control.retention_candidates() FROM PUBLIC;
    WITH added AS (
        INSERT INTO control.retention_quarantine(kind,record_key,reason)
        SELECT CASE c.kind WHEN 'checkpoint' THEN 'worker_checkpoints'
            WHEN 'worker_result' THEN 'worker_results' ELSE c.kind END,
            c.record_key,'original_expiry_unknown'
        FROM control.retention_candidates() c WHERE NOT c.source_known
        ON CONFLICT(kind,record_key) DO NOTHING RETURNING 1
    ) UPDATE control.storage_usage SET control_bytes=control_bytes+
        (SELECT count(*)*1024 FROM added) WHERE singleton;


    CREATE FUNCTION control.cleanup_expired_payloads(batch_limit integer DEFAULT 64)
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
                SELECT control.retention_json_bytes(p.input) INTO amount
                    FROM payload.work_tasks p WHERE p.task_id::text=candidate.record_key;
                UPDATE payload.work_tasks SET input=NULL
                    WHERE task_id::text=candidate.record_key AND input IS NOT NULL;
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
                SELECT control.retention_json_bytes(p.record) INTO amount FROM
                    payload.result_validations p WHERE p.validation_id::text=candidate.record_key;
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
                ON CONFLICT(delivery_id) DO NOTHING;
                GET DIAGNOSTICS changed=ROW_COUNT;
                IF changed=1 THEN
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

    CREATE FUNCTION control.finish_artifact_cleanup(id uuid,expected_token uuid) RETURNS boolean
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE a control.artifacts%ROWTYPE; candidate record;
        amount bigint:=0; original_bytes bigint:=0;
    BEGIN
        PERFORM singleton FROM control.storage_usage FOR UPDATE;
        SELECT * INTO a FROM control.artifacts WHERE artifact_id=id FOR UPDATE;
        IF NOT FOUND OR a.token IS DISTINCT FROM expected_token THEN RETURN false; END IF;
        IF EXISTS(SELECT 1 FROM control.retention_removals r WHERE r.kind='artifact'
            AND r.record_key=id::text) AND a.reserved_bytes=0
            AND NOT EXISTS(SELECT 1 FROM payload.artifacts p WHERE p.artifact_id=id)
        THEN RETURN true; END IF;
        SELECT * INTO candidate FROM control.retention_candidates() c
            WHERE c.kind='artifact' AND c.record_key=id::text;
        IF NOT FOUND OR candidate.source_known IS NOT TRUE
            OR candidate.removal_blocked IS NOT FALSE OR candidate.delete_by IS NULL
            OR candidate.delete_by>clock_timestamp() THEN RETURN false; END IF;
        SELECT coalesce(control.retention_json_bytes(p.manifest)+
            control.retention_json_bytes(p.origin_metadata),0)
            INTO amount FROM payload.artifacts p WHERE p.artifact_id=id;
        SELECT coalesce(control.retention_json_bytes(p.metadata),0)
            INTO original_bytes FROM payload.origin_contents p
            WHERE p.artifact_id=id AND p.data IS NULL;
        DELETE FROM payload.artifacts p WHERE p.artifact_id=id;
        DELETE FROM payload.origin_contents p WHERE p.artifact_id=id AND p.data IS NULL;
        IF FOUND THEN
            PERFORM control.prove_retention_removal('registered_content',id::text,
                candidate.delete_by,coalesce(original_bytes,0));
        END IF;
        UPDATE control.artifacts SET state='failed',reserved_bytes=0 WHERE artifact_id=id;
        PERFORM control.prove_retention_removal(
            'artifact',id::text,candidate.delete_by,coalesce(amount,0));
        RETURN true;
    END $$;
    REVOKE ALL ON FUNCTION control.finish_artifact_cleanup(uuid,uuid) FROM PUBLIC;
    """)

    op.execute("""
    ALTER TABLE control.observations ADD COLUMN retention_delete_by timestamptz;
    -- Copy only already authenticated bounds with their original receipt. This
    -- separate monotonic pin leaves historical JSON and its binding untouched.
    UPDATE control.observations o SET retention_delete_by=least(
        control.retention_timestamp(o.record#>>'{retention,deleteBy}'),
        control.retention_timestamp(o.record->>'receivedAt')+
            p.knowledge_seconds*interval '1 second')
        FROM control.retention_policy p WHERE p.singleton AND
            control.retention_timestamp(o.record->>'receivedAt') IS NOT NULL AND
            control.retention_timestamp(o.record#>>'{retention,deleteBy}') IS NOT NULL;
    UPDATE control.retained_contents r SET delete_by=least(r.delete_by,r.collected_at+
        (CASE r.content_class WHEN 'input' THEN p.input_seconds
            WHEN 'result' THEN p.result_seconds ELSE p.knowledge_seconds END)*interval '1 second')
        FROM control.retention_policy p WHERE p.singleton;
    UPDATE control.performance_samples s SET delete_by=least(s.delete_by,
        control.retention_timestamp(coalesce(s.record->>'settledAt',s.record->>'requestedAt'))+
            p.history_seconds*interval '1 second')
        FROM control.retention_policy p WHERE p.singleton AND s.record IS NOT NULL
            AND s.delete_by IS NOT NULL AND control.retention_timestamp(
                coalesce(s.record->>'settledAt',s.record->>'requestedAt')) IS NOT NULL;

    CREATE FUNCTION control.clamp_observation_insert() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE first_received timestamptz; original_bound timestamptz; seconds integer;
    BEGIN
        first_received:=control.retention_timestamp(NEW.record->>'receivedAt');
        original_bound:=control.retention_timestamp(NEW.record#>>'{retention,deleteBy}');
        IF first_received IS NULL OR original_bound IS NULL
            OR NEW.retention_delete_by IS NULL THEN
            NEW.retention_delete_by:=NULL;
            RETURN NEW;
        END IF;
        SELECT knowledge_seconds INTO seconds FROM control.retention_policy WHERE singleton;
        IF seconds IS NULL THEN NEW.retention_delete_by:=NULL;
        ELSE NEW.retention_delete_by:=least(NEW.retention_delete_by,original_bound,
            first_received+seconds*interval '1 second'); END IF;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.clamp_observation_insert() FROM PUBLIC;
    CREATE TRIGGER pin_observation_receipt BEFORE INSERT ON control.observations
        FOR EACH ROW EXECUTE FUNCTION control.clamp_observation_insert();

    CREATE FUNCTION control.clamp_performance_insert() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE first_received timestamptz; seconds integer;
    BEGIN
        first_received:=control.retention_timestamp(coalesce(
            NEW.record->>'settledAt',NEW.record->>'requestedAt'));
        IF first_received IS NULL OR NEW.delete_by IS NULL THEN
            RAISE EXCEPTION 'performance_retention_unknown' USING ERRCODE='22023';
        END IF;
        SELECT history_seconds INTO seconds FROM control.retention_policy WHERE singleton;
        IF seconds IS NULL THEN
            RAISE EXCEPTION 'performance_retention_unknown' USING ERRCODE='22023';
        END IF;
        NEW.delete_by:=least(NEW.delete_by,first_received+seconds*interval '1 second');
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.clamp_performance_insert() FROM PUBLIC;
    CREATE TRIGGER pin_performance_receipt BEFORE INSERT ON control.performance_samples
        FOR EACH ROW EXECUTE FUNCTION control.clamp_performance_insert();

    CREATE FUNCTION control.tighten_retention_policy() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    BEGIN
        -- Persist every decrease before the operator transaction acknowledges it.
        -- Raising a later profile applies to new collections only. No clocks or
        -- unknown original bindings are manufactured, and no raw bytes are removed.
        PERFORM singleton FROM control.storage_usage WHERE singleton FOR UPDATE;
        IF NEW.input_seconds<OLD.input_seconds OR NEW.result_seconds<OLD.result_seconds
            OR NEW.knowledge_seconds<OLD.knowledge_seconds THEN
            UPDATE control.retained_contents SET delete_by=least(delete_by,collected_at+
                (CASE content_class WHEN 'input' THEN NEW.input_seconds
                    WHEN 'result' THEN NEW.result_seconds ELSE NEW.knowledge_seconds END)
                    *interval '1 second')
                WHERE (content_class='input' AND NEW.input_seconds<OLD.input_seconds)
                    OR (content_class='result' AND NEW.result_seconds<OLD.result_seconds)
                    OR (content_class='knowledge' AND NEW.knowledge_seconds<OLD.knowledge_seconds);
            UPDATE control.artifacts a SET delete_by=least(a.delete_by,
                control.retention_timestamp(p.origin_metadata#>>'{retention,collectedAt}')+
                    (CASE coalesce(p.origin_metadata->>'contentClass','input')
                        WHEN 'input' THEN NEW.input_seconds WHEN 'result' THEN NEW.result_seconds
                        ELSE NEW.knowledge_seconds END)*interval '1 second')
                FROM payload.artifacts p WHERE p.artifact_id=a.artifact_id
                    AND control.retention_timestamp(
                        p.origin_metadata#>>'{retention,collectedAt}') IS NOT NULL
                    AND CASE coalesce(p.origin_metadata->>'contentClass','input')
                        WHEN 'input' THEN NEW.input_seconds<OLD.input_seconds
                        WHEN 'result' THEN NEW.result_seconds<OLD.result_seconds
                        WHEN 'knowledge' THEN NEW.knowledge_seconds<OLD.knowledge_seconds
                        ELSE false END;
        END IF;
        IF NEW.input_seconds<OLD.input_seconds THEN
            UPDATE control.work_requests SET delete_by=least(delete_by,
                received_at+NEW.input_seconds*interval '1 second')
                WHERE received_at IS NOT NULL AND delete_by IS NOT NULL;
            UPDATE control.work_tasks SET input_delete_by=least(input_delete_by,
                input_collected_at+NEW.input_seconds*interval '1 second')
                WHERE input_received AND input_collected_at IS NOT NULL
                    AND input_delete_by IS NOT NULL;
        END IF;
        IF NEW.result_seconds<OLD.result_seconds THEN
            UPDATE control.worker_result_retention SET delete_by=least(delete_by,
                created_at+NEW.result_seconds*interval '1 second')
                WHERE created_at IS NOT NULL AND delete_by IS NOT NULL;
        END IF;
        IF NEW.knowledge_seconds<OLD.knowledge_seconds THEN
            UPDATE control.worker_checkpoints SET delete_by=least(delete_by,
                control.retention_timestamp(record->>'createdAt')+
                    NEW.knowledge_seconds*interval '1 second')
                WHERE delete_by IS NOT NULL AND
                    control.retention_timestamp(record->>'createdAt') IS NOT NULL;
            UPDATE control.observations SET retention_delete_by=least(retention_delete_by,
                control.retention_timestamp(record->>'receivedAt')+
                    NEW.knowledge_seconds*interval '1 second')
                WHERE retention_delete_by IS NOT NULL AND
                    control.retention_timestamp(record->>'receivedAt') IS NOT NULL;
        END IF;
        IF NEW.input_seconds<OLD.input_seconds OR NEW.result_seconds<OLD.result_seconds THEN
            UPDATE control.retention_bindings SET delete_by=least(delete_by,
                first_collected_at+(CASE content_role WHEN 'input' THEN NEW.input_seconds
                    ELSE NEW.result_seconds END)*interval '1 second')
                WHERE first_collected_at IS NOT NULL AND delete_by IS NOT NULL AND
                    ((content_role='input' AND kind IN ('broker_action','plan_body')
                        AND NEW.input_seconds<OLD.input_seconds)
                    OR (content_role='result' AND kind='broker_result'
                        AND NEW.result_seconds<OLD.result_seconds));
        END IF;
        IF NEW.history_seconds<OLD.history_seconds THEN
            UPDATE control.commands SET history_delete_by=least(history_delete_by,
                recorded_at+NEW.history_seconds*interval '1 second')
                WHERE history_delete_by IS NOT NULL AND recorded_at IS NOT NULL;
            UPDATE control.disclosure_decisions SET history_delete_by=least(history_delete_by,
                created_at+NEW.history_seconds*interval '1 second')
                WHERE history_delete_by IS NOT NULL AND created_at IS NOT NULL;
            UPDATE control.disclosure_offers SET history_delete_by=least(history_delete_by,
                received_at+NEW.history_seconds*interval '1 second')
                WHERE history_delete_by IS NOT NULL AND received_at IS NOT NULL;
            UPDATE control.disclosure_sends SET history_delete_by=least(history_delete_by,
                created_at+NEW.history_seconds*interval '1 second')
                WHERE history_delete_by IS NOT NULL AND created_at IS NOT NULL;
            UPDATE control.membership_change_events SET history_delete_by=least(history_delete_by,
                recorded_at+NEW.history_seconds*interval '1 second')
                WHERE history_delete_by IS NOT NULL AND recorded_at IS NOT NULL;
            UPDATE control.work_attempts SET history_delete_by=least(history_delete_by,
                created_at+NEW.history_seconds*interval '1 second')
                WHERE history_delete_by IS NOT NULL AND created_at IS NOT NULL;
            UPDATE control.inbox SET history_delete_by=least(history_delete_by,
                control.retention_timestamp(coalesce(receipt->> 'receivedAt' ,receipt->>
                    'recordedAt' ))+NEW.history_seconds*interval '1 second' )
                WHERE history_delete_by IS NOT NULL AND
                    control.retention_timestamp(coalesce(receipt->> 'receivedAt' ,receipt->>
                    'recordedAt' )) IS NOT NULL;
            UPDATE control.outbox SET history_delete_by=least(history_delete_by,
                collected_at+NEW.history_seconds*interval '1 second')
                WHERE history_delete_by IS NOT NULL AND collected_at IS NOT NULL;
            UPDATE payload.membership_reasons SET history_delete_by=least(history_delete_by,
                recorded_at+NEW.history_seconds*interval '1 second')
                WHERE history_delete_by IS NOT NULL AND recorded_at IS NOT NULL;
            UPDATE control.performance_samples SET delete_by=least(delete_by,
                control.retention_timestamp(coalesce(record->>'settledAt',record->>'requestedAt'))+
                    NEW.history_seconds*interval '1 second')
                WHERE record IS NOT NULL AND delete_by IS NOT NULL AND control.retention_timestamp(
                    coalesce(record->>'settledAt',record->>'requestedAt')) IS NOT NULL;
        END IF;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.tighten_retention_policy() FROM PUBLIC;
    CREATE TRIGGER persist_retention_decreases AFTER UPDATE OF input_seconds,result_seconds,
        knowledge_seconds,history_seconds ON control.retention_policy
        FOR EACH ROW WHEN (NEW.input_seconds<OLD.input_seconds
            OR NEW.result_seconds<OLD.result_seconds
            OR NEW.knowledge_seconds<OLD.knowledge_seconds
            OR NEW.history_seconds<OLD.history_seconds)
        EXECUTE FUNCTION control.tighten_retention_policy();
    """)


def downgrade() -> None:
    """Do not restore expired bytes or discard immutable removal evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
