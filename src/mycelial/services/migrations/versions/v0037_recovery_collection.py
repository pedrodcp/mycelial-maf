"""Pin original collection custody and detect retention-policy changes without ABA."""

from alembic import op

revision = "0037_recovery_collection"
down_revision = "0036_recovery_deletion"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep first-plan relays immutable and separate from payload collection grants."""
    op.execute("""
    ALTER TABLE control.retention_policy ADD COLUMN revision bigint NOT NULL DEFAULT 1
        CHECK(revision BETWEEN 1 AND 9007199254740991);
    CREATE FUNCTION control.advance_retention_revision() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_retention_revision'; END IF;
        IF NEW.revision IS DISTINCT FROM OLD.revision THEN
            RAISE EXCEPTION 'immutable_retention_revision';
        END IF;
        IF ROW(NEW.input_seconds,NEW.result_seconds,NEW.knowledge_seconds,
                NEW.history_seconds,NEW.configuration_seconds)
            IS DISTINCT FROM ROW(OLD.input_seconds,OLD.result_seconds,OLD.knowledge_seconds,
                OLD.history_seconds,OLD.configuration_seconds) THEN
            IF OLD.revision>=9007199254740991 THEN
                RAISE EXCEPTION 'retention_revision_exhausted';
            END IF;
            NEW.revision=OLD.revision+1;
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_retention_revision BEFORE UPDATE OR DELETE
        ON control.retention_policy FOR EACH ROW
        EXECUTE FUNCTION control.advance_retention_revision();
    CREATE TABLE control.recovery_collection_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        authority_kind text NOT NULL CHECK(authority_kind='agent'),
        authority_id uuid NOT NULL,owner_id uuid NOT NULL,stream_id uuid NOT NULL,
        epoch bigint NOT NULL CHECK(epoch BETWEEN 1 AND 9007199254740991),service_id uuid NOT NULL
    );
    CREATE TABLE control.recovery_collection_outbox (
        content_id uuid PRIMARY KEY REFERENCES control.origin_contents(artifact_id),
        transaction_id uuid NOT NULL UNIQUE,
        request_binding_sha256 varchar(64) NOT NULL
            CHECK(request_binding_sha256 ~ '^[0-9a-f]{64}$'),
        collection_plan jsonb NOT NULL CHECK(jsonb_typeof(collection_plan)='object'
            AND octet_length(collection_plan::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE FUNCTION control.pin_collection_enrollment() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN RAISE EXCEPTION 'immutable_collection_enrollment'; END $$;
    CREATE TRIGGER immutable_collection_enrollment BEFORE UPDATE OR DELETE
        ON control.recovery_collection_enrollment FOR EACH ROW
        EXECUTE FUNCTION control.pin_collection_enrollment();
    CREATE FUNCTION control.pin_collection_outbox() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_collection_capture'; END IF;
        IF TG_OP='UPDATE' AND (NEW.content_id IS DISTINCT FROM OLD.content_id
            OR NEW.transaction_id IS DISTINCT FROM OLD.transaction_id
            OR NEW.request_binding_sha256 IS DISTINCT FROM OLD.request_binding_sha256
            OR NEW.collection_plan IS DISTINCT FROM OLD.collection_plan
            OR NEW.intent_receipt IS DISTINCT FROM OLD.intent_receipt
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_collection_capture';
        END IF;
        IF NEW.collection_plan->>'contentId' IS DISTINCT FROM NEW.content_id::text
            OR NEW.collection_plan->'sourceIds' IS DISTINCT FROM '[]'::jsonb
            OR NEW.intent_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256'
                OR NEW.terminal_receipt->'authorityRef' IS DISTINCT FROM
                    NEW.intent_receipt->'authorityRef'
                OR NEW.terminal_receipt->>'streamId'
                    IS DISTINCT FROM NEW.intent_receipt->>'streamId'
                OR NEW.terminal_receipt->>'epoch'
                    IS DISTINCT FROM NEW.intent_receipt->>'epoch')) THEN
            RAISE EXCEPTION 'invalid_collection_capture';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_collection_outbox BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_collection_outbox FOR EACH ROW
        EXECUTE FUNCTION control.pin_collection_outbox();
    REVOKE ALL ON control.recovery_collection_enrollment,control.recovery_collection_outbox
        FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.advance_retention_revision(),control.pin_collection_enrollment(),
        control.pin_collection_outbox() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard pinned collection identities or reset policy revision evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
