"""Pin source capture enrollment and exact committed coordinator relay records."""

from alembic import op

revision = "0034_recovery_capture"
down_revision = "0033_network_backup_view"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep enrolled identities and business capsules immutable; no replay/delete grants."""
    op.execute("""
    CREATE TABLE control.recovery_capture_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        authority_id uuid NOT NULL,stream_id uuid NOT NULL,
        epoch bigint NOT NULL CHECK(epoch BETWEEN 1 AND 9007199254740991),
        service_id uuid NOT NULL
    );
    CREATE TABLE control.recovery_journal_outbox (
        transaction_id uuid PRIMARY KEY,
        after_generation bigint NOT NULL UNIQUE
            CHECK(after_generation BETWEEN 1 AND 9007199254740991),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=1024),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE FUNCTION control.pin_recovery_outbox() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='UPDATE' AND (NEW.transaction_id<>OLD.transaction_id
            OR NEW.after_generation<>OLD.after_generation
            OR NEW.intent_receipt<>OLD.intent_receipt OR NEW.capsule<>OLD.capsule
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_recovery_capture';
        END IF;
        IF (NEW.intent_receipt->>'transactionId') IS DISTINCT FROM NEW.transaction_id::text
            OR (NEW.intent_receipt->>'phase') IS DISTINCT FROM 'intent'
            OR (NEW.capsule->>'kind') IS DISTINCT FROM 'coordinator_fenced'
            OR (NEW.capsule->>'afterGeneration') IS DISTINCT FROM NEW.after_generation::text
            OR (NEW.capsule->>'intentHash') IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
            OR (NEW.terminal_receipt IS NOT NULL AND (
                (NEW.terminal_receipt->>'phase') IS DISTINCT FROM 'commit'
                OR (NEW.terminal_receipt->>'transactionId')
                    IS DISTINCT FROM NEW.transaction_id::text
                OR (NEW.terminal_receipt->>'bindingSha256') IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256')) THEN
            RAISE EXCEPTION 'invalid_recovery_capture';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_recovery_outbox BEFORE INSERT OR UPDATE
        ON control.recovery_journal_outbox FOR EACH ROW
        EXECUTE FUNCTION control.pin_recovery_outbox();
    REVOKE ALL ON control.recovery_capture_enrollment,control.recovery_journal_outbox FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_recovery_outbox() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase independently reserved transition identities on rollback."""
    raise RuntimeError("service_schema_downgrade_not_supported")
