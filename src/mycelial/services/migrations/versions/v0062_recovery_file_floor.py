"""Add explicit original-file floor coverage without reinterpreting historical capsules."""

from alembic import op

revision = "0062_recovery_file_floor"
down_revision = "0061_recovery_file_staging"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Accept the new closed family while retaining exact operator mutation guards."""
    op.execute("""
    CREATE OR REPLACE FUNCTION control.pin_retention_floor_operation() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_retention_floor_operation'; END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.operation_id,NEW.transaction_id,NEW.request_binding_sha256,
                NEW.before_revision,NEW.after_revision,NEW.desired_periods,NEW.capsule)
            IS DISTINCT FROM ROW(OLD.operation_id,OLD.transaction_id,OLD.request_binding_sha256,
                OLD.before_revision,OLD.after_revision,OLD.desired_periods,OLD.capsule)
            OR (OLD.applied_revision IS NOT NULL AND
                ROW(NEW.applied_revision,NEW.applied_periods,NEW.mutation_xid,NEW.local_gap,
                    NEW.intent_receipt) IS DISTINCT FROM
                ROW(OLD.applied_revision,OLD.applied_periods,OLD.mutation_xid,OLD.local_gap,
                    OLD.intent_receipt))
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_retention_floor_operation';
        END IF;
        IF NEW.capsule IS NOT NULL AND (
            NEW.capsule->>'kind' IS DISTINCT FROM 'original_retention_floor'
            OR coalesce(NEW.capsule->>'family','') NOT IN
                ('original_collection','original_and_file_collection')
            OR NEW.capsule->>'operationId' IS DISTINCT FROM NEW.operation_id::text
            OR NEW.capsule->>'requestBindingSha256' IS DISTINCT FROM NEW.request_binding_sha256
            OR NEW.capsule->>'beforeRetentionRevision' IS DISTINCT FROM NEW.before_revision::text
            OR NEW.capsule->>'afterRetentionRevision' IS DISTINCT FROM NEW.after_revision::text
            OR NEW.capsule->>'coveredThroughRetentionRevision'
                IS DISTINCT FROM NEW.before_revision::text
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM repeat('0',64)) THEN
            RAISE EXCEPTION 'invalid_retention_floor_operation';
        END IF;
        IF NEW.intent_receipt IS NOT NULL AND (
            NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.intent_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
            OR NEW.intent_receipt->'authorityRef' IS DISTINCT FROM jsonb_build_object(
                'kind','agent','id',(SELECT authority_id::text
                    FROM control.recovery_retention_floor_enrollment WHERE singleton))
            OR NEW.intent_receipt->>'streamId' IS DISTINCT FROM (SELECT stream_id::text
                    FROM control.recovery_retention_floor_enrollment WHERE singleton)
            OR NEW.intent_receipt->>'epoch' IS DISTINCT FROM (SELECT epoch::text
                    FROM control.recovery_retention_floor_enrollment WHERE singleton)) THEN
            RAISE EXCEPTION 'invalid_retention_floor_receipt';
        END IF;
        IF NEW.terminal_receipt IS NOT NULL AND (
            NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
            OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
            OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                NEW.intent_receipt->>'bindingSha256'
            OR NEW.terminal_receipt->'authorityRef' IS DISTINCT FROM
                NEW.intent_receipt->'authorityRef'
            OR NEW.terminal_receipt->>'streamId' IS DISTINCT FROM
                NEW.intent_receipt->>'streamId'
            OR NEW.terminal_receipt->>'epoch' IS DISTINCT FROM NEW.intent_receipt->>'epoch') THEN
            RAISE EXCEPTION 'invalid_retention_floor_receipt';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TABLE control.recovery_file_floor_health (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        capture_gap boolean NOT NULL DEFAULT false,
        latest_gap_xid varchar(20) CHECK(latest_gap_xid ~ '^[0-9]{1,20}$')
    );
    INSERT INTO control.recovery_file_floor_health(singleton) VALUES(true);
    CREATE FUNCTION control.pin_file_floor_health() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP<>'UPDATE' OR NEW.singleton IS DISTINCT FROM OLD.singleton
            OR NOT NEW.capture_gap THEN RAISE EXCEPTION 'immutable_file_floor_gap'; END IF;
        NEW.latest_gap_xid:=pg_current_xact_id()::text;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_file_floor_gap BEFORE UPDATE OR DELETE
        ON control.recovery_file_floor_health FOR EACH ROW
        EXECUTE FUNCTION control.pin_file_floor_health();
    CREATE FUNCTION control.file_floor_capture_pending(content uuid) RETURNS boolean
    LANGUAGE SQL STABLE SECURITY DEFINER SET search_path=pg_catalog,control AS $$
        SELECT (content IS NULL OR EXISTS(SELECT 1
            FROM control.recovery_file_collection_outbox WHERE content_id=content)) AND (
            EXISTS(SELECT 1 FROM control.recovery_file_floor_health WHERE capture_gap)
            OR EXISTS(SELECT 1 FROM control.recovery_retention_floor_operations o
                WHERE o.applied_revision IS NOT NULL
                    AND o.capsule->>'family'='original_and_file_collection'
                    AND (o.terminal_receipt IS NULL OR o.local_gap)
                    AND (content IS NULL OR EXISTS(SELECT 1
                        FROM control.recovery_file_collection_outbox f
                        WHERE f.content_id=content AND
                            (f.collection_plan->>'retentionPolicyRevision')::bigint
                                <=o.before_revision
                            AND EXISTS(SELECT 1
                                FROM jsonb_array_elements(o.capsule->'floors') rule
                                WHERE rule->>'contentClass'=
                                    f.collection_plan->>'contentClass')))))
    $$;
    REVOKE ALL ON control.recovery_file_floor_health FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_file_floor_health(),
        control.file_floor_capture_pending(uuid) FROM PUBLIC;
    CREATE OR REPLACE FUNCTION control.require_retention_floor_operation() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE captured record; periods jsonb;
    BEGIN
        IF ROW(NEW.input_seconds,NEW.result_seconds,NEW.knowledge_seconds,
                NEW.history_seconds,NEW.configuration_seconds)
            IS NOT DISTINCT FROM ROW(OLD.input_seconds,OLD.result_seconds,OLD.knowledge_seconds,
                OLD.history_seconds,OLD.configuration_seconds) THEN RETURN NEW; END IF;
        IF NOT EXISTS(SELECT 1 FROM control.recovery_retention_floor_enrollment WHERE singleton)
            THEN RETURN NEW; END IF;
        periods:=jsonb_build_object('input_seconds',NEW.input_seconds,
            'result_seconds',NEW.result_seconds,'knowledge_seconds',NEW.knowledge_seconds,
            'history_seconds',NEW.history_seconds,'configuration_seconds',NEW.configuration_seconds);
        IF EXISTS(SELECT 1 FROM control.recovery_file_floor_health
            WHERE singleton AND capture_gap AND latest_gap_xid=pg_current_xact_id()::text)
            AND NEW.input_seconds<=OLD.input_seconds
            AND NEW.result_seconds<=OLD.result_seconds
            AND NEW.knowledge_seconds<=OLD.knowledge_seconds
            AND NEW.history_seconds<=OLD.history_seconds
            AND (OLD.configuration_seconds IS NULL OR (NEW.configuration_seconds IS NOT NULL
                AND NEW.configuration_seconds<=OLD.configuration_seconds)) THEN RETURN NEW; END IF;
        SELECT o.* INTO captured FROM control.recovery_retention_floor_operations o
            JOIN control.recovery_retention_floor_enrollment e ON e.singleton
            WHERE o.mutation_xid=pg_current_xact_id()::text
                AND o.before_revision=OLD.revision AND o.applied_revision=NEW.revision
                AND o.applied_periods=periods AND e.database_role=current_user;
        IF NOT FOUND THEN RAISE EXCEPTION 'retention_floor_operation_required'; END IF;
        IF captured.local_gap THEN
            IF NEW.input_seconds>OLD.input_seconds OR NEW.result_seconds>OLD.result_seconds
                OR NEW.knowledge_seconds>OLD.knowledge_seconds
                OR NEW.history_seconds>OLD.history_seconds
                OR (OLD.configuration_seconds IS NOT NULL AND
                    (NEW.configuration_seconds IS NULL
                        OR NEW.configuration_seconds>OLD.configuration_seconds)) THEN
                RAISE EXCEPTION 'retention_floor_gap_cannot_increase';
            END IF;
        ELSIF captured.applied_periods IS DISTINCT FROM captured.desired_periods
            OR (captured.capsule IS NOT NULL AND captured.intent_receipt IS NULL) THEN
            RAISE EXCEPTION 'retention_floor_intent_required';
        END IF;
        RETURN NEW;
    END $$;
    CREATE OR REPLACE FUNCTION control.prove_retention_removal(
        k text,key text,expiry timestamptz,bytes bigint)
    RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE added integer; prepaid boolean;
    BEGIN
        IF bytes<0 OR expiry IS NULL OR expiry>clock_timestamp() THEN
            RAISE EXCEPTION 'invalid_retention_removal' USING ERRCODE='22023';
        END IF;
        INSERT INTO control.retention_removals VALUES(k,key,expiry,clock_timestamp(),bytes)
            ON CONFLICT(kind,record_key) DO NOTHING;
        GET DIAGNOSTICS added=ROW_COUNT;
        IF added=1 THEN
            -- First file admission precharges its two fixed local proofs.
            SELECT k IN ('registered_content','artifact') AND EXISTS(
                SELECT 1 FROM control.recovery_file_collection_outbox
                WHERE content_id::text=key) INTO prepaid;
            UPDATE control.storage_usage SET
                control_bytes=control_bytes+CASE WHEN prepaid THEN 0 ELSE 1024 END,
                payload_bytes=payload_bytes-bytes
            WHERE singleton AND control_bytes+CASE WHEN prepaid THEN 0 ELSE 1024 END<=134217728
                AND payload_bytes>=bytes;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'retention_accounting_unavailable' USING ERRCODE='54000';
            END IF;
        END IF;
    END $$;
    """)


def downgrade() -> None:
    """Keep independently captured file floors and their original revision boundary."""
    raise RuntimeError("service_schema_downgrade_not_supported")
