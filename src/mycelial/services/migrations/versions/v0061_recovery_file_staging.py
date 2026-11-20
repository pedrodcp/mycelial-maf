"""Keep immutable staging proposals and terminal observations before releasing file quota."""

from alembic import op

revision = "0061_recovery_file_staging"
down_revision = "0060_recovery_consent"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Require independently planned staging while preserving cleanup without custody RPC."""
    op.execute("""
    CREATE TABLE control.recovery_file_staging_health (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        capture_gap boolean NOT NULL DEFAULT false,
        latest_gap_xid varchar(20) CHECK(latest_gap_xid ~ '^[0-9]{1,20}$')
    );
    INSERT INTO control.recovery_file_staging_health(singleton) VALUES(true);
    CREATE TABLE control.recovery_file_staging (
        staging_id uuid PRIMARY KEY,
        content_id uuid NOT NULL,
        previous_token uuid,
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        staging_plan jsonb NOT NULL CHECK(jsonb_typeof(staging_plan)='object'
            AND octet_length(staging_plan::text)<=8192),
        due_at timestamptz NOT NULL,
        intent_receipt jsonb CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        admission_xid varchar(20) CHECK(admission_xid ~ '^[0-9]{1,20}$'),
        end_outcome varchar(10) CHECK(end_outcome IN ('available','failed','abandoned')),
        ended_at timestamptz,
        end_xid varchar(20) CHECK(end_xid ~ '^[0-9]{1,20}$'),
        completion jsonb CHECK(jsonb_typeof(completion)='object'
            AND octet_length(completion::text)<=16384),
        completion_xid varchar(20) CHECK(completion_xid ~ '^[0-9]{1,20}$'),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        UNIQUE NULLS NOT DISTINCT(content_id,previous_token),
        CHECK(admission_xid IS NULL OR intent_receipt IS NOT NULL),
        CHECK((end_outcome IS NULL)=(ended_at IS NULL)),
        CHECK((end_outcome IS NULL)=(end_xid IS NULL)),
        CHECK(end_outcome IS NULL OR admission_xid IS NOT NULL),
        CHECK((completion IS NULL)=(completion_xid IS NULL)),
        CHECK(completion IS NULL OR admission_xid IS NOT NULL),
        CHECK(terminal_receipt IS NULL OR completion IS NOT NULL)
    );
    CREATE FUNCTION control.pin_file_staging_health() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP<>'UPDATE' OR NEW.singleton IS DISTINCT FROM OLD.singleton
            OR NOT NEW.capture_gap THEN RAISE EXCEPTION 'immutable_file_staging_gap'; END IF;
        NEW.latest_gap_xid:=pg_current_xact_id()::text;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_file_staging_gap BEFORE UPDATE OR DELETE
        ON control.recovery_file_staging_health FOR EACH ROW
        EXECUTE FUNCTION control.pin_file_staging_health();
    CREATE FUNCTION control.pin_file_staging() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_file_staging'; END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.staging_id,NEW.content_id,NEW.previous_token,NEW.profile_sha256,
                NEW.staging_plan,NEW.due_at)
            IS DISTINCT FROM ROW(OLD.staging_id,OLD.content_id,OLD.previous_token,
                OLD.profile_sha256,OLD.staging_plan,OLD.due_at)
            OR (OLD.intent_receipt IS NOT NULL
                AND NEW.intent_receipt IS DISTINCT FROM OLD.intent_receipt)
            OR (OLD.admission_xid IS NOT NULL
                AND NEW.admission_xid IS DISTINCT FROM OLD.admission_xid)
            OR (OLD.end_outcome IS NOT NULL
                AND ROW(NEW.end_outcome,NEW.ended_at,NEW.end_xid)
                IS DISTINCT FROM ROW(OLD.end_outcome,OLD.ended_at,OLD.end_xid))
            OR (OLD.completion IS NOT NULL AND ROW(NEW.completion,NEW.completion_xid)
                IS DISTINCT FROM ROW(OLD.completion,OLD.completion_xid))
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_file_staging';
        END IF;
        IF NEW.staging_plan->>'stagingId' IS DISTINCT FROM NEW.staging_id::text
            OR NEW.staging_plan->>'contentId' IS DISTINCT FROM NEW.content_id::text
            OR (NEW.staging_plan->>'dueBy')::timestamptz IS DISTINCT FROM NEW.due_at
            OR (NEW.intent_receipt IS NOT NULL
                AND NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent')
            OR (NEW.completion IS NOT NULL AND (
                NEW.completion->>'kind' IS DISTINCT FROM 'file_staging_finished'
                OR NEW.completion->'stagingPlan' IS DISTINCT FROM NEW.staging_plan
                OR NEW.completion->>'outcome' IS DISTINCT FROM NEW.end_outcome
                OR (NEW.completion->>'outcomeObservedAt')::timestamptz
                    IS DISTINCT FROM NEW.ended_at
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
                OR NEW.terminal_receipt->>'epoch' IS DISTINCT FROM
                    NEW.intent_receipt->>'epoch')) THEN
            RAISE EXCEPTION 'invalid_file_staging';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_file_staging BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_file_staging FOR EACH ROW
        EXECUTE FUNCTION control.pin_file_staging();
    CREATE FUNCTION control.require_file_staging_capture() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE captured record;
    BEGIN
        IF NOT EXISTS(SELECT 1 FROM control.recovery_file_collection_enrollment WHERE singleton)
            THEN RETURN NEW; END IF;
        IF TG_OP='INSERT' OR (NEW.state='receiving' AND NEW.token IS DISTINCT FROM OLD.token) THEN
            SELECT * INTO captured FROM control.recovery_file_staging
                WHERE staging_id=NEW.token AND content_id=NEW.artifact_id;
            IF NOT FOUND OR captured.admission_xid IS DISTINCT FROM pg_current_xact_id()::text
                OR captured.intent_receipt IS NULL
                OR NEW.due_by>captured.due_at
                OR NEW.due_by<=clock_timestamp()
                OR captured.staging_plan->>'contentSha256' IS DISTINCT FROM NEW.content_sha256
                OR captured.staging_plan->>'artifactBindingSha256'
                    IS DISTINCT FROM NEW.binding_sha256
                OR captured.staging_plan->>'sizeBytes' IS DISTINCT FROM NEW.size_bytes::text
                OR NEW.reserved_bytes IS DISTINCT FROM NEW.size_bytes
                OR NEW.delete_by>(captured.staging_plan->>'deleteBy')::timestamptz THEN
                RAISE EXCEPTION 'file_staging_intent_required';
            END IF;
        ELSIF NEW.state IS DISTINCT FROM OLD.state
            OR NEW.reserved_bytes IS DISTINCT FROM OLD.reserved_bytes THEN
            IF NEW.state='failed' AND NEW.reserved_bytes IN (0,OLD.reserved_bytes) AND EXISTS(
                SELECT 1 FROM control.recovery_file_staging_health WHERE capture_gap
                    AND latest_gap_xid=pg_current_xact_id()::text) THEN RETURN NEW; END IF;
            -- Available-file expiry has separate owning evidence. This trigger
            -- covers receiving attempts and failed/abandoned staging only.
            IF OLD.state='available' THEN RETURN NEW; END IF;
            SELECT * INTO captured FROM control.recovery_file_staging
                WHERE staging_id=OLD.token AND content_id=OLD.artifact_id;
            IF FOUND AND NEW.state='failed' AND NEW.reserved_bytes=OLD.reserved_bytes
                AND captured.end_outcome IN ('failed','abandoned')
                AND captured.end_xid=pg_current_xact_id()::text THEN RETURN NEW; END IF;
            IF NOT FOUND OR captured.completion_xid IS DISTINCT FROM pg_current_xact_id()::text
                OR captured.completion IS NULL
                OR (NEW.state='available' AND
                    captured.completion->>'outcome' IS DISTINCT FROM 'available')
                OR (NEW.state='failed' AND (
                    captured.completion->>'outcome' NOT IN ('failed','abandoned')
                    OR captured.completion->'namespaceRemoved' IS DISTINCT FROM 'true'::jsonb
                    OR captured.completion->>'releasedBytes'
                        IS DISTINCT FROM OLD.reserved_bytes::text
                    OR NEW.reserved_bytes<>0)) THEN
                RAISE EXCEPTION 'file_staging_terminal_required';
            END IF;
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER require_file_staging_capture BEFORE INSERT OR UPDATE ON control.artifacts
        FOR EACH ROW EXECUTE FUNCTION control.require_file_staging_capture();
    REVOKE ALL ON control.recovery_file_staging,control.recovery_file_staging_health FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_file_staging_health(),control.pin_file_staging(),
        control.require_file_staging_capture() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard first attempts, namespace-removal evidence, or uncertain reservations."""
    raise RuntimeError("service_schema_downgrade_not_supported")
