"""Capture owner consent CAS operations and preserve restrictive local capture gaps."""

from alembic import op

revision = "0060_recovery_consent"
down_revision = "0059_recovery_task_derivation"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Require typed consent relays after enrollment without delaying local denial."""
    op.execute("""
    CREATE TABLE control.recovery_consent_health (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        capture_gap boolean NOT NULL DEFAULT false,
        latest_gap_xid varchar(20) CHECK(latest_gap_xid ~ '^[0-9]{1,20}$')
    );
    INSERT INTO control.recovery_consent_health(singleton) VALUES(true);
    CREATE TABLE control.recovery_consent_outbox (
        content_id uuid NOT NULL REFERENCES control.origin_contents(artifact_id),
        before_revision bigint NOT NULL CHECK(before_revision BETWEEN 1 AND 9007199254740990),
        after_revision bigint NOT NULL CHECK(after_revision=before_revision+1),
        transaction_id uuid NOT NULL UNIQUE,
        binding_sha256 varchar(64) NOT NULL CHECK(binding_sha256 ~ '^[0-9a-f]{64}$'),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=8192),
        profile_sha256 varchar(64) CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        intent_receipt jsonb CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        mutation_xid varchar(20) NOT NULL CHECK(mutation_xid ~ '^[0-9]{1,20}$'),
        local_gap boolean NOT NULL,
        PRIMARY KEY(content_id,before_revision),
        CHECK(local_gap OR intent_receipt IS NOT NULL),
        CHECK(intent_receipt IS NULL OR profile_sha256 IS NOT NULL),
        CHECK(terminal_receipt IS NULL OR intent_receipt IS NOT NULL)
    );
    CREATE FUNCTION control.pin_consent_health() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP<>'UPDATE' OR NEW.singleton IS DISTINCT FROM OLD.singleton
            OR NOT NEW.capture_gap THEN RAISE EXCEPTION 'immutable_consent_gap'; END IF;
        NEW.latest_gap_xid:=pg_current_xact_id()::text;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_consent_gap BEFORE UPDATE OR DELETE
        ON control.recovery_consent_health FOR EACH ROW
        EXECUTE FUNCTION control.pin_consent_health();
    CREATE FUNCTION control.pin_consent_outbox() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_consent_outbox'; END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.content_id,NEW.before_revision,NEW.after_revision,NEW.transaction_id,
                NEW.binding_sha256,NEW.capsule,NEW.mutation_xid,NEW.local_gap)
            IS DISTINCT FROM ROW(OLD.content_id,OLD.before_revision,OLD.after_revision,
                OLD.transaction_id,OLD.binding_sha256,OLD.capsule,OLD.mutation_xid,OLD.local_gap)
            OR (OLD.profile_sha256 IS NOT NULL
                AND NEW.profile_sha256 IS DISTINCT FROM OLD.profile_sha256)
            OR (OLD.intent_receipt IS NOT NULL
                AND NEW.intent_receipt IS DISTINCT FROM OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_consent_outbox';
        END IF;
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'content_consent_changed'
            OR NEW.capsule->>'contentId' IS DISTINCT FROM NEW.content_id::text
            OR NEW.capsule->>'beforeRevision' IS DISTINCT FROM NEW.before_revision::text
            OR NEW.capsule->>'afterRevision' IS DISTINCT FROM NEW.after_revision::text
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM repeat('0',64)
            OR NEW.capsule->>'captureMode' IS DISTINCT FROM
                (CASE WHEN NEW.local_gap THEN 'observed_denial' ELSE 'prior_intent' END)
            OR (NEW.local_gap AND NEW.capsule->'allowed' IS DISTINCT FROM 'false'::jsonb)
            OR (NEW.intent_receipt IS NOT NULL AND (
                NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
                OR NEW.intent_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
                OR NEW.intent_receipt->>'bindingSha256' IS DISTINCT FROM NEW.binding_sha256))
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM NEW.binding_sha256
                OR NEW.terminal_receipt->'authorityRef' IS DISTINCT FROM
                    NEW.intent_receipt->'authorityRef'
                OR NEW.terminal_receipt->>'streamId' IS DISTINCT FROM
                    NEW.intent_receipt->>'streamId'
                OR NEW.terminal_receipt->>'epoch' IS DISTINCT FROM
                    NEW.intent_receipt->>'epoch')) THEN
            RAISE EXCEPTION 'invalid_consent_outbox';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_consent_outbox BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_consent_outbox FOR EACH ROW
        EXECUTE FUNCTION control.pin_consent_outbox();
    CREATE FUNCTION control.require_consent_capture() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF ROW(NEW.control_retention_allowed,NEW.revision)
            IS NOT DISTINCT FROM ROW(OLD.control_retention_allowed,OLD.revision)
            THEN RETURN NEW; END IF;
        IF NOT EXISTS(SELECT 1 FROM control.recovery_collection_enrollment WHERE singleton)
            AND NOT EXISTS(SELECT 1 FROM control.recovery_file_collection_enrollment
                WHERE singleton)
            AND NOT EXISTS(SELECT 1 FROM control.recovery_consent_outbox)
            AND NOT EXISTS(SELECT 1 FROM control.recovery_consent_health WHERE capture_gap)
            THEN RETURN NEW; END IF;
        IF NEW.revision<>OLD.revision+1 THEN RAISE EXCEPTION 'invalid_consent_revision'; END IF;
        IF NOT NEW.control_retention_allowed AND EXISTS(
            SELECT 1 FROM control.recovery_consent_health WHERE singleton AND capture_gap
                AND latest_gap_xid=pg_current_xact_id()::text) THEN RETURN NEW; END IF;
        IF NOT EXISTS(SELECT 1 FROM control.recovery_consent_outbox o
            WHERE o.content_id=NEW.artifact_id AND o.before_revision=OLD.revision
                AND o.after_revision=NEW.revision AND o.mutation_xid=pg_current_xact_id()::text
                AND o.capsule->'beforeAllowed'=to_jsonb(OLD.control_retention_allowed)
                AND o.capsule->'allowed'=to_jsonb(NEW.control_retention_allowed)
                AND o.capsule->>'contentSha256'=OLD.content_sha256
                AND o.capsule->>'metadataSha256'=OLD.metadata_sha256
                AND (NOT o.local_gap OR NOT NEW.control_retention_allowed)) THEN
            RAISE EXCEPTION 'consent_capture_required';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER require_consent_capture BEFORE UPDATE ON control.origin_contents
        FOR EACH ROW EXECUTE FUNCTION control.require_consent_capture();
    REVOKE ALL ON control.recovery_consent_health,control.recovery_consent_outbox FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_consent_health(),control.pin_consent_outbox(),
        control.require_consent_capture() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard owner denials, consent identities, or uncertain publication evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
