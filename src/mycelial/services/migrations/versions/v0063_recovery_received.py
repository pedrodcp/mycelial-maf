"""Retain received first clocks, bounded copy plans, and actual available completions."""

from alembic import op

revision = "0063_recovery_received"
down_revision = "0062_recovery_file_floor"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Guard received reservation and availability while keeping custody outside source SQL."""
    op.execute("""
    CREATE TABLE control.recovery_received_collections (
        content_id uuid PRIMARY KEY,
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        collection_plan jsonb NOT NULL CHECK(jsonb_typeof(collection_plan)='object'
            AND octet_length(collection_plan::text)<=32768),
        intent_receipt jsonb CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        admission_xid varchar(20) CHECK(admission_xid ~ '^[0-9]{1,20}$'),
        completion jsonb CHECK(jsonb_typeof(completion)='object'
            AND octet_length(completion::text)<=40960),
        completion_xid varchar(20) CHECK(completion_xid ~ '^[0-9]{1,20}$'),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        CHECK(admission_xid IS NULL OR intent_receipt IS NOT NULL),
        CHECK((completion IS NULL)=(completion_xid IS NULL)),
        CHECK(completion IS NULL OR admission_xid IS NOT NULL),
        CHECK(terminal_receipt IS NULL OR completion IS NOT NULL)
    );
    CREATE FUNCTION control.pin_received_collection() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_received_collection'; END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.content_id,NEW.profile_sha256,NEW.collection_plan)
            IS DISTINCT FROM ROW(OLD.content_id,OLD.profile_sha256,OLD.collection_plan)
            OR (OLD.intent_receipt IS NOT NULL
                AND NEW.intent_receipt IS DISTINCT FROM OLD.intent_receipt)
            OR (OLD.admission_xid IS NOT NULL
                AND NEW.admission_xid IS DISTINCT FROM OLD.admission_xid)
            OR (OLD.completion IS NOT NULL AND ROW(NEW.completion,NEW.completion_xid)
                IS DISTINCT FROM ROW(OLD.completion,OLD.completion_xid))
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_received_collection';
        END IF;
        IF NEW.collection_plan#>>'{inputs,contentId}' IS DISTINCT FROM NEW.content_id::text
            OR (NEW.intent_receipt IS NOT NULL AND
                NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent')
            OR (NEW.completion IS NOT NULL AND (
                NEW.completion->>'kind' IS DISTINCT FROM 'received_collection_available'
                OR NEW.completion->'collectionPlan' IS DISTINCT FROM NEW.collection_plan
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
                OR NEW.terminal_receipt->>'epoch'
                    IS DISTINCT FROM NEW.intent_receipt->>'epoch')) THEN
            RAISE EXCEPTION 'invalid_received_collection';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_received_collection BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_received_collections FOR EACH ROW
        EXECUTE FUNCTION control.pin_received_collection();
    CREATE FUNCTION control.require_received_collection() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE captured record;
    BEGIN
        SELECT * INTO captured FROM control.recovery_received_collections
            WHERE content_id=NEW.artifact_id;
        IF NOT FOUND THEN RETURN NEW; END IF;
        IF TG_OP='INSERT' OR (NEW.state='receiving' AND NEW.token IS DISTINCT FROM OLD.token) THEN
            IF captured.admission_xid IS NULL OR captured.intent_receipt IS NULL
                OR NEW.content_sha256 IS DISTINCT FROM
                    captured.collection_plan#>>'{inputs,contentSha256}'
                OR NEW.size_bytes>(captured.collection_plan->>'maximumBytes')::bigint
                OR NEW.delete_by>(captured.collection_plan->>'effectiveDeleteBy')::timestamptz THEN
                RAISE EXCEPTION 'received_collection_intent_required';
            END IF;
        ELSIF NEW.state='available' AND OLD.state<>'available' THEN
            IF captured.completion IS NULL
                OR captured.completion_xid IS DISTINCT FROM pg_current_xact_id()::text
                OR captured.completion->>'stagingId' IS DISTINCT FROM NEW.token::text
                OR captured.completion->>'sizeBytes' IS DISTINCT FROM NEW.size_bytes::text
                OR NEW.reserved_bytes IS DISTINCT FROM NEW.size_bytes
                OR captured.completion->>'artifactBindingSha256'
                    IS DISTINCT FROM NEW.binding_sha256
                OR (captured.completion->>'effectiveDeleteBy')::timestamptz
                    IS DISTINCT FROM NEW.delete_by THEN
                RAISE EXCEPTION 'received_collection_completion_required';
            END IF;
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER require_received_collection BEFORE INSERT OR UPDATE ON control.artifacts
        FOR EACH ROW EXECUTE FUNCTION control.require_received_collection();
    CREATE FUNCTION control.require_received_origin() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE captured record;
    BEGIN
        SELECT * INTO captured FROM control.recovery_received_collections
            WHERE content_id=NEW.artifact_id;
        IF NOT FOUND THEN RETURN NEW; END IF;
        IF captured.completion IS NULL
            OR captured.completion_xid IS DISTINCT FROM pg_current_xact_id()::text
            OR NEW.metadata_sha256 IS DISTINCT FROM captured.completion->>'metadataSha256'
            OR NEW.content_sha256 IS DISTINCT FROM
                captured.collection_plan#>>'{inputs,contentSha256}'
            OR NEW.revision<>1 OR NEW.control_retention_allowed THEN
            RAISE EXCEPTION 'received_origin_capture_required';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER require_received_origin BEFORE INSERT ON control.origin_contents
        FOR EACH ROW EXECUTE FUNCTION control.require_received_origin();
    REVOKE ALL ON control.recovery_received_collections FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_received_collection(),control.require_received_collection(),
        control.require_received_origin() FROM PUBLIC;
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
                WHERE content_id::text=key UNION ALL
                SELECT 1 FROM control.recovery_received_collections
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
    """Never discard received first clocks, unknown attempts, or available-copy evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
