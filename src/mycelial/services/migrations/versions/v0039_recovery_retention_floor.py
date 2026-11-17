"""Pin protected operator retention requests and guard enrolled policy mutations."""

from alembic import op

revision = "0039_recovery_retention_floor"
down_revision = "0038_recovery_accounting"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep bounded immutable plans and gaps outside runtime mutation authority."""
    op.execute("""
    CREATE TABLE control.recovery_retention_floor_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        authority_id uuid NOT NULL,owner_id uuid NOT NULL,stream_id uuid NOT NULL,
        epoch bigint NOT NULL CHECK(epoch BETWEEN 1 AND 9007199254740991),
        service_id uuid NOT NULL,database_role name NOT NULL,
        source_uid bigint NOT NULL CHECK(source_uid BETWEEN 0 AND 4294967295)
    );
    CREATE TABLE control.recovery_retention_floor_operations (
        operation_id uuid PRIMARY KEY, transaction_id uuid NOT NULL UNIQUE,
        request_binding_sha256 varchar(64) NOT NULL
            CHECK(request_binding_sha256 ~ '^[0-9a-f]{64}$'),
        before_revision bigint NOT NULL CHECK(before_revision BETWEEN 1 AND 9007199254740991),
        after_revision bigint NOT NULL CHECK(after_revision BETWEEN before_revision
            AND least(before_revision+1,9007199254740991)),
        desired_periods jsonb NOT NULL CHECK(jsonb_typeof(desired_periods)='object'
            AND octet_length(desired_periods::text)<=1024),
        capsule jsonb CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=8192),
        intent_receipt jsonb CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        applied_periods jsonb CHECK(jsonb_typeof(applied_periods)='object'
            AND octet_length(applied_periods::text)<=1024),
        applied_revision bigint CHECK(applied_revision BETWEEN before_revision AND after_revision),
        mutation_xid varchar(20) CHECK(mutation_xid ~ '^[0-9]{1,20}$'),
        local_gap boolean NOT NULL DEFAULT false,
        CHECK((applied_revision IS NULL)=(applied_periods IS NULL)),
        CHECK((applied_revision IS NULL)=(mutation_xid IS NULL)),
        CHECK(NOT local_gap OR (applied_revision IS NOT NULL AND terminal_receipt IS NULL)),
        CHECK(intent_receipt IS NULL OR capsule IS NOT NULL),
        CHECK(terminal_receipt IS NULL OR (intent_receipt IS NOT NULL
            AND applied_revision IS NOT NULL AND NOT local_gap))
    );
    CREATE FUNCTION control.pin_retention_floor_enrollment() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN RAISE EXCEPTION 'immutable_retention_floor_enrollment'; END $$;
    CREATE TRIGGER immutable_retention_floor_enrollment BEFORE UPDATE OR DELETE
        ON control.recovery_retention_floor_enrollment FOR EACH ROW
        EXECUTE FUNCTION control.pin_retention_floor_enrollment();
    CREATE FUNCTION control.pin_retention_floor_operation() RETURNS trigger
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
            OR NEW.capsule->>'family' IS DISTINCT FROM 'original_collection'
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
    CREATE TRIGGER immutable_retention_floor_operation BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_retention_floor_operations FOR EACH ROW
        EXECUTE FUNCTION control.pin_retention_floor_operation();
    CREATE FUNCTION control.require_retention_floor_operation() RETURNS trigger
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
    -- Alphabetic order follows immutable_retention_revision, so NEW.revision is
    -- already advanced; no generic session setting can bypass the typed relay.
    CREATE TRIGGER require_retention_floor_operation BEFORE UPDATE ON control.retention_policy
        FOR EACH ROW EXECUTE FUNCTION control.require_retention_floor_operation();
    REVOKE ALL ON control.recovery_retention_floor_enrollment,
        control.recovery_retention_floor_operations FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_retention_floor_enrollment(),
        control.pin_retention_floor_operation(),control.require_retention_floor_operation()
        FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard restrictive floors, immutable operation identities or local capture gaps."""
    raise RuntimeError("service_schema_downgrade_not_supported")
