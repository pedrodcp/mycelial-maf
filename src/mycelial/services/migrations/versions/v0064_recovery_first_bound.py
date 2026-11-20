"""Keep finite first-retention proposals and actual owning completions atomic."""

from alembic import op

revision = "0064_recovery_first_bound"
down_revision = "0063_recovery_received"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Reserve immutable first clocks and prepaid progress without archived private bodies."""
    op.execute("""
    CREATE TABLE control.recovery_retention_enrollment (
        record_kind varchar(32) PRIMARY KEY CHECK(record_kind IN (
            'configuration_body','event_configuration','network_configuration',
            'work_request','task_input','worker_result','plan_body','broker_action','broker_result',
            'work_attempt','validation','disclosure_decision','disclosure_send','disclosure_offer',
            'membership_event','membership_reason','command_result','safety_result',
            'performance','observation','inbox','outbox')),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        trust_sha256 varchar(64) NOT NULL CHECK(trust_sha256 ~ '^[0-9a-f]{64}$'),
        producer_service_id uuid NOT NULL,
        producer_key_id varchar(128) NOT NULL,
        capture_gap boolean NOT NULL DEFAULT false
    );
    CREATE FUNCTION control.pin_retention_enrollment() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' OR (TG_OP='UPDATE' AND (
            ROW(NEW.record_kind,NEW.profile_sha256,NEW.trust_sha256,
                NEW.producer_service_id,NEW.producer_key_id)
            IS DISTINCT FROM ROW(OLD.record_kind,OLD.profile_sha256,OLD.trust_sha256,
                OLD.producer_service_id,OLD.producer_key_id)
            OR (OLD.capture_gap AND NOT NEW.capture_gap))) THEN
            RAISE EXCEPTION 'immutable_retention_enrollment';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_retention_enrollment BEFORE UPDATE OR DELETE
        ON control.recovery_retention_enrollment FOR EACH ROW
        EXECUTE FUNCTION control.pin_retention_enrollment();
    CREATE TABLE control.recovery_retention_records (
        record_kind varchar(32) NOT NULL REFERENCES control.recovery_retention_enrollment,
        record_id uuid NOT NULL,
        record_key_sha256 varchar(64) NOT NULL CHECK(record_key_sha256 ~ '^[0-9a-f]{64}$'),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        bound_plan jsonb NOT NULL CHECK(jsonb_typeof(bound_plan)='object'
            AND octet_length(bound_plan::text)<=16384),
        intent_receipt jsonb CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        admission_xid varchar(20),
        completion jsonb CHECK(jsonb_typeof(completion)='object'
            AND octet_length(completion::text)<=24576),
        completion_xid varchar(20),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        PRIMARY KEY(record_kind,record_id), UNIQUE(record_kind,record_key_sha256),
        CHECK(admission_xid IS NULL OR intent_receipt IS NOT NULL),
        CHECK((completion IS NULL)=(completion_xid IS NULL)),
        CHECK(terminal_receipt IS NULL OR completion IS NOT NULL)
    );
    CREATE FUNCTION control.pin_retention_record() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_retention_record'; END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.record_kind,NEW.record_id,NEW.record_key_sha256,NEW.profile_sha256,NEW.bound_plan)
            IS DISTINCT FROM ROW(OLD.record_kind,OLD.record_id,OLD.record_key_sha256,
                OLD.profile_sha256,OLD.bound_plan)
            OR (OLD.intent_receipt IS NOT NULL AND NEW.intent_receipt IS DISTINCT FROM
                OLD.intent_receipt)
            OR (OLD.admission_xid IS NOT NULL AND NEW.admission_xid IS DISTINCT FROM
                OLD.admission_xid)
            OR (OLD.completion IS NOT NULL AND ROW(NEW.completion,NEW.completion_xid)
                IS DISTINCT FROM ROW(OLD.completion,OLD.completion_xid))
            OR (OLD.terminal_receipt IS NOT NULL AND NEW.terminal_receipt IS DISTINCT FROM
                OLD.terminal_receipt)
        ) THEN RAISE EXCEPTION 'immutable_retention_record'; END IF;
        IF NEW.bound_plan#>>'{recordRef,recordKind}' IS DISTINCT FROM NEW.record_kind
            OR NEW.bound_plan#>>'{recordRef,recordId}' IS DISTINCT FROM NEW.record_id::text
            OR NEW.bound_plan#>>'{recordRef,recordKeySha256}' IS DISTINCT FROM NEW.record_key_sha256
            OR (NEW.completion IS NOT NULL AND (
                NEW.completion->>'kind' IS DISTINCT FROM 'first_retention_bound'
                OR NEW.completion->'boundPlan' IS DISTINCT FROM NEW.bound_plan
                OR NEW.completion->>'intentHash' IS DISTINCT FROM
                NEW.intent_receipt->>'recordHash'))
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM
                NEW.intent_receipt->>'transactionId'
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                NEW.intent_receipt->>'bindingSha256'
                OR NEW.terminal_receipt->'authorityRef' IS DISTINCT FROM
                NEW.intent_receipt->'authorityRef'
                OR NEW.terminal_receipt->>'streamId' IS DISTINCT FROM
                NEW.intent_receipt->>'streamId'
                OR NEW.terminal_receipt->>'epoch' IS DISTINCT FROM NEW.intent_receipt->>'epoch'))
        THEN RAISE EXCEPTION 'invalid_retention_record'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_retention_record BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_retention_records FOR EACH ROW EXECUTE FUNCTION
                control.pin_retention_record();

    CREATE FUNCTION control.first_retention_clock(k text,id uuid,fallback timestamptz)
    RETURNS timestamptz LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE captured record;
    BEGIN
        SELECT * INTO captured FROM control.recovery_retention_records
            WHERE record_kind=k AND record_id=id;
        IF NOT FOUND THEN
            IF EXISTS(SELECT 1 FROM control.recovery_retention_enrollment WHERE record_kind=k) THEN
                RAISE EXCEPTION 'first_retention_intent_required';
            END IF;
            RETURN fallback;
        END IF;
        IF captured.intent_receipt IS NULL OR captured.completion IS NOT NULL THEN
            RAISE EXCEPTION 'first_retention_intent_required';
        END IF;
        RETURN (captured.bound_plan->>'collectedAt')::timestamptz;
    END $$;
    CREATE OR REPLACE FUNCTION control.pin_configuration_insert() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE seconds integer;
    BEGIN
        SELECT configuration_seconds INTO seconds FROM control.retention_policy WHERE singleton;
        IF seconds IS NULL THEN RAISE EXCEPTION 'configuration_retention_unconfigured'; END IF;
        NEW.collected_at:=control.first_retention_clock('configuration_body',NEW.body_id,clock_timestamp());
        IF EXISTS(SELECT 1 FROM control.recovery_retention_records WHERE
                record_kind='configuration_body' AND record_id=NEW.body_id) THEN
            NEW.original_delete_by:=(SELECT (bound_plan->>'originalDeleteBy')::timestamptz
                FROM control.recovery_retention_records WHERE
                record_kind='configuration_body' AND record_id=NEW.body_id);
        ELSE
            NEW.original_delete_by:=least(NEW.original_delete_by,
                NEW.collected_at+seconds*interval '1 second');
        END IF;
        NEW.effective_delete_by:=least(NEW.effective_delete_by,NEW.original_delete_by,
            NEW.collected_at+seconds*interval '1 second');
        RETURN NEW;
    END $$;
    CREATE FUNCTION control.admit_configuration_body() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    BEGIN
        PERFORM control.first_retention_clock('configuration_body',NEW.body_id,clock_timestamp());
        UPDATE control.recovery_retention_records SET admission_xid=pg_current_xact_id()::text
            WHERE record_kind='configuration_body' AND record_id=NEW.body_id;
        RETURN NEW;
    END $$;
    CREATE TRIGGER admit_configuration_body AFTER INSERT ON payload.definition_bodies
        FOR EACH ROW EXECUTE FUNCTION control.admit_configuration_body();
    CREATE FUNCTION control.complete_retention_record() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE current_row record;
    BEGIN
        SELECT * INTO current_row FROM control.recovery_retention_records
            WHERE record_kind=NEW.record_kind AND record_id=NEW.record_id;
        IF current_row.admission_xid=pg_current_xact_id()::text THEN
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
    CREATE CONSTRAINT TRIGGER complete_retention_record AFTER INSERT OR UPDATE
        ON control.recovery_retention_records DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION control.complete_retention_record();
    REVOKE ALL ON control.recovery_retention_enrollment,control.recovery_retention_records
                FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_retention_enrollment(),control.pin_retention_record(),
        control.first_retention_clock(text,uuid,timestamptz),control.admit_configuration_body(),
        control.complete_retention_record() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard first clocks, independent intents, or actual completion evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
