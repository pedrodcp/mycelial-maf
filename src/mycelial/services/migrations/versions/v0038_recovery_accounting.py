"""Retain charged issuance relays without making copied accounting current authority."""

from alembic import op

revision = "0038_recovery_accounting"
down_revision = "0037_recovery_collection"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep allocation identity, first issuance and publication evidence immutable."""
    op.execute("""
    CREATE TABLE control.recovery_accounting_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        authority_kind text NOT NULL CHECK(authority_kind='agent'),
        authority_id uuid NOT NULL,owner_id uuid NOT NULL,stream_id uuid NOT NULL,
        epoch bigint NOT NULL CHECK(epoch BETWEEN 1 AND 9007199254740991),service_id uuid NOT NULL
    );
    CREATE TABLE control.recovery_accounting_outbox (
        allocation_id uuid PRIMARY KEY REFERENCES control.request_allocations(allocation_id),
        transaction_id uuid NOT NULL UNIQUE,
        inputs jsonb NOT NULL CHECK(jsonb_typeof(inputs)='object'
            AND octet_length(inputs::text)<=2048),
        issuance_plan jsonb NOT NULL CHECK(jsonb_typeof(issuance_plan)='object'
            AND octet_length(issuance_plan::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE FUNCTION control.pin_accounting_enrollment() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN RAISE EXCEPTION 'immutable_accounting_enrollment'; END $$;
    CREATE TRIGGER immutable_accounting_enrollment BEFORE UPDATE OR DELETE
        ON control.recovery_accounting_enrollment FOR EACH ROW
        EXECUTE FUNCTION control.pin_accounting_enrollment();
    CREATE FUNCTION control.pin_accounting_outbox() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_accounting_capture'; END IF;
        IF TG_OP='UPDATE' AND (NEW.allocation_id IS DISTINCT FROM OLD.allocation_id
            OR NEW.transaction_id IS DISTINCT FROM OLD.transaction_id
            OR NEW.inputs IS DISTINCT FROM OLD.inputs
            OR NEW.issuance_plan IS DISTINCT FROM OLD.issuance_plan
            OR NEW.intent_receipt IS DISTINCT FROM OLD.intent_receipt
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_accounting_capture';
        END IF;
        IF NEW.issuance_plan->>'allocationId' IS DISTINCT FROM NEW.allocation_id::text
            OR NEW.intent_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.issuance_plan->>'unitsCharged' IS DISTINCT FROM '1'
            OR NEW.issuance_plan->>'reservationHeld' IS DISTINCT FROM 'true'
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
            RAISE EXCEPTION 'invalid_accounting_capture';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_accounting_outbox BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_accounting_outbox FOR EACH ROW
        EXECUTE FUNCTION control.pin_accounting_outbox();
    REVOKE ALL ON control.recovery_accounting_enrollment,control.recovery_accounting_outbox
        FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_accounting_enrollment(),control.pin_accounting_outbox()
        FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never reset spent allocation identities or erase unresolved publication barriers."""
    raise RuntimeError("service_schema_downgrade_not_supported")
