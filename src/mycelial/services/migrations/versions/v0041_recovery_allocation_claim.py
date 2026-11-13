"""Retain first provider claims before exposing usable claimed allocation records."""

from alembic import op

revision = "0041_recovery_allocation_claim"
down_revision = "0040_recovery_allocation_closure"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep pinned claim plans and publication receipts immutable and bounded."""
    op.execute("""
    CREATE TABLE control.recovery_allocation_claims (
        allocation_id uuid PRIMARY KEY REFERENCES control.request_allocations(allocation_id),
        goal_id uuid NOT NULL REFERENCES control.goals(goal_id),transaction_id uuid NOT NULL UNIQUE,
        claim jsonb NOT NULL CHECK(jsonb_typeof(claim)='object'
            AND octet_length(claim::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE FUNCTION control.pin_allocation_claim() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_allocation_claim'; END IF;
        IF TG_OP='UPDATE' AND (ROW(NEW.allocation_id,NEW.goal_id,NEW.transaction_id,NEW.claim,
                NEW.intent_receipt) IS DISTINCT FROM ROW(OLD.allocation_id,OLD.goal_id,
                OLD.transaction_id,OLD.claim,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_allocation_claim';
        END IF;
        IF NEW.claim->>'kind' IS DISTINCT FROM 'allocation_claimed'
            OR NEW.claim->>'allocationId' IS DISTINCT FROM NEW.allocation_id::text
            OR NEW.claim->>'goalId' IS DISTINCT FROM NEW.goal_id::text
            OR NEW.claim->>'reservationHeld' IS DISTINCT FROM 'true'
            OR NEW.claim->>'unitsCharged' IS DISTINCT FROM '1'
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.intent_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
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
            RAISE EXCEPTION 'invalid_allocation_claim';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_allocation_claim BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_allocation_claims FOR EACH ROW
        EXECUTE FUNCTION control.pin_allocation_claim();
    REVOKE ALL ON control.recovery_allocation_claims FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_allocation_claim() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase pending claim evidence or reopen an already claimed allocation."""
    raise RuntimeError("service_schema_downgrade_not_supported")
