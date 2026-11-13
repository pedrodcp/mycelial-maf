"""Keep operator revocation custody separate from runtime fencing credentials."""

from alembic import op

revision = "0035_recovery_revocation"
down_revision = "0034_recovery_capture"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Install bounded immutable operator relays without granting runtime writes."""
    op.execute("""
    CREATE TABLE control.recovery_revocation_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        authority_kind text NOT NULL CHECK(authority_kind IN ('agent','network')),
        authority_id uuid NOT NULL,stream_id uuid NOT NULL,
        epoch bigint NOT NULL CHECK(epoch BETWEEN 1 AND 9007199254740991),
        service_id uuid NOT NULL
    );
    CREATE TABLE control.recovery_revocation_outbox (
        transaction_id uuid PRIMARY KEY,
        target_sha256 varchar(64) NOT NULL UNIQUE CHECK(target_sha256 ~ '^[0-9a-f]{64}$'),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=16384),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE FUNCTION control.pin_revocation_enrollment() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        RAISE EXCEPTION 'immutable_revocation_enrollment';
    END $$;
    CREATE TRIGGER immutable_revocation_enrollment BEFORE UPDATE OR DELETE
        ON control.recovery_revocation_enrollment FOR EACH ROW
        EXECUTE FUNCTION control.pin_revocation_enrollment();
    CREATE FUNCTION control.pin_revocation_outbox() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN
            RAISE EXCEPTION 'immutable_revocation_capture';
        END IF;
        IF TG_OP='UPDATE' AND (NEW.transaction_id IS DISTINCT FROM OLD.transaction_id
            OR NEW.target_sha256 IS DISTINCT FROM OLD.target_sha256
            OR NEW.intent_receipt IS DISTINCT FROM OLD.intent_receipt
            OR NEW.capsule IS DISTINCT FROM OLD.capsule
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_revocation_capture';
        END IF;
        IF (NEW.intent_receipt->>'transactionId') IS DISTINCT FROM NEW.transaction_id::text
            OR (NEW.intent_receipt->>'phase') IS DISTINCT FROM 'intent'
            OR (NEW.capsule->>'kind') IS DISTINCT FROM 'identity_revoked'
            OR (NEW.capsule->>'referenceKind') IS NULL
            OR (NEW.capsule->>'referenceKind') NOT IN ('issuer','client','proof','client_key')
            OR (NEW.capsule->>'issuer') IS NULL OR (NEW.capsule->>'reference') IS NULL
            OR (NEW.capsule->>'intentHash') IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
            OR (NEW.terminal_receipt IS NOT NULL AND (
                (NEW.terminal_receipt->>'phase') IS DISTINCT FROM 'commit'
                OR (NEW.terminal_receipt->>'transactionId')
                    IS DISTINCT FROM NEW.transaction_id::text
                OR (NEW.terminal_receipt->>'bindingSha256') IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256'
                OR (NEW.terminal_receipt->'authorityRef') IS DISTINCT FROM
                    NEW.intent_receipt->'authorityRef'
                OR (NEW.terminal_receipt->>'streamId') IS DISTINCT FROM
                    NEW.intent_receipt->>'streamId'
                OR (NEW.terminal_receipt->>'epoch') IS DISTINCT FROM NEW.intent_receipt->>'epoch'))
        THEN
            RAISE EXCEPTION 'invalid_revocation_capture';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_revocation_outbox BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_revocation_outbox FOR EACH ROW
        EXECUTE FUNCTION control.pin_revocation_outbox();
    REVOKE ALL ON control.recovery_revocation_enrollment,control.recovery_revocation_outbox
        FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_revocation_enrollment(),control.pin_revocation_outbox()
        FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard irreversible denials or independently reserved transition identities."""
    raise RuntimeError("service_schema_downgrade_not_supported")
