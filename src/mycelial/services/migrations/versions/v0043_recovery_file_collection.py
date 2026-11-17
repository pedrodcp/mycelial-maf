"""Retain first file plans and actual completion beyond payload expiry."""

from alembic import op

revision = "0043_recovery_file_collection"
down_revision = "0042_recovery_derived_collection"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep completion facts immutable without granting availability from a reservation."""
    op.execute("""
    CREATE TABLE control.recovery_file_collection_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        authority_id uuid NOT NULL,owner_id uuid NOT NULL,stream_id uuid NOT NULL,
        epoch bigint NOT NULL CHECK(epoch BETWEEN 1 AND 9007199254740991),service_id uuid NOT NULL
    );
    CREATE TABLE control.recovery_file_collection_outbox (
        content_id uuid PRIMARY KEY REFERENCES control.artifacts(artifact_id),
        transaction_id uuid NOT NULL UNIQUE,
        inputs jsonb NOT NULL CHECK(jsonb_typeof(inputs)='object'
            AND octet_length(inputs::text)<=4096),
        collection_plan jsonb NOT NULL CHECK(jsonb_typeof(collection_plan)='object'
            AND octet_length(collection_plan::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        completion jsonb CHECK(jsonb_typeof(completion)='object'
            AND octet_length(completion::text)<=8192),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        CHECK(terminal_receipt IS NULL OR completion IS NOT NULL)
    );
    CREATE FUNCTION control.pin_file_collection_enrollment() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN RAISE EXCEPTION 'immutable_file_collection_enrollment'; END $$;
    CREATE TRIGGER immutable_file_collection_enrollment BEFORE UPDATE OR DELETE
        ON control.recovery_file_collection_enrollment FOR EACH ROW
        EXECUTE FUNCTION control.pin_file_collection_enrollment();
    CREATE FUNCTION control.pin_file_collection_outbox() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_file_collection_capture'; END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.content_id,NEW.transaction_id,NEW.inputs,NEW.collection_plan,NEW.intent_receipt)
                IS DISTINCT FROM ROW(OLD.content_id,OLD.transaction_id,OLD.inputs,
                    OLD.collection_plan,OLD.intent_receipt)
            OR (OLD.completion IS NOT NULL AND NEW.completion IS DISTINCT FROM OLD.completion)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_file_collection_capture';
        END IF;
        IF NEW.inputs->>'contentId' IS DISTINCT FROM NEW.content_id::text
            OR NEW.collection_plan->>'contentId' IS DISTINCT FROM NEW.content_id::text
            OR NEW.collection_plan->'sourceIds' IS DISTINCT FROM '[]'::jsonb
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.intent_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
            OR (NEW.completion IS NOT NULL AND (
                NEW.completion->>'kind' IS DISTINCT FROM 'file_collection_available'
                OR NEW.completion->>'contentId' IS DISTINCT FROM NEW.content_id::text
                OR NEW.completion->>'contentSha256'
                    IS DISTINCT FROM NEW.collection_plan->>'contentSha256'
                OR NEW.completion->>'sizeBytes' IS DISTINCT FROM NEW.collection_plan->>'sizeBytes'
                OR NEW.completion->>'metadataSha256'
                    IS DISTINCT FROM NEW.collection_plan->>'metadataSha256'
                OR NEW.completion->>'artifactBindingSha256'
                    IS DISTINCT FROM NEW.collection_plan->>'artifactBindingSha256'
                OR NEW.completion->>'intentHash' IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
                OR NEW.completion->>'planBindingSha256'
                    IS DISTINCT FROM NEW.intent_receipt->>'bindingSha256'))
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
                OR NEW.terminal_receipt->>'bindingSha256'
                    IS DISTINCT FROM NEW.intent_receipt->>'bindingSha256'
                OR NEW.terminal_receipt->'authorityRef'
                    IS DISTINCT FROM NEW.intent_receipt->'authorityRef'
                OR NEW.terminal_receipt->>'streamId'
                    IS DISTINCT FROM NEW.intent_receipt->>'streamId'
                OR NEW.terminal_receipt->>'epoch'
                    IS DISTINCT FROM NEW.intent_receipt->>'epoch')) THEN
            RAISE EXCEPTION 'invalid_file_collection_capture';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_file_collection_outbox BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_file_collection_outbox FOR EACH ROW
        EXECUTE FUNCTION control.pin_file_collection_outbox();
    CREATE FUNCTION control.pin_file_origin_floor() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    BEGIN
        IF NEW.data IS NULL THEN
            UPDATE control.retained_contents r SET delete_by=least(r.delete_by,a.delete_by)
                FROM control.artifacts a WHERE a.artifact_id=NEW.artifact_id
                    AND r.content_id=NEW.artifact_id;
        END IF;
        RETURN NEW;
    END $$;
    -- Run after origin_retention created immutable lineage. Policy decreases
    -- during staging shorten the minimal ledger without rewriting first metadata.
    CREATE TRIGGER zz_pin_file_origin_floor AFTER INSERT ON payload.origin_contents
        FOR EACH ROW EXECUTE FUNCTION control.pin_file_origin_floor();
    REVOKE ALL ON control.recovery_file_collection_enrollment,
        control.recovery_file_collection_outbox FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_file_collection_enrollment(),
        control.pin_file_collection_outbox(),control.pin_file_origin_floor() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard first clocks, physical reservations or verified completion facts."""
    raise RuntimeError("service_schema_downgrade_not_supported")
