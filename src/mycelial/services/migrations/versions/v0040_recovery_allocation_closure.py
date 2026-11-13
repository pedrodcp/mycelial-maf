"""Retain definite unclaimed-window closure before reusing outstanding capacity."""

from alembic import op

revision = "0040_recovery_allocation_closure"
down_revision = "0039_recovery_retention_floor"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep source closure relays immutable and independently published before reuse."""
    op.execute("""
    CREATE TABLE control.recovery_allocation_closures (
        allocation_id uuid PRIMARY KEY REFERENCES control.request_allocations(allocation_id),
        goal_id uuid NOT NULL REFERENCES control.goals(goal_id),transaction_id uuid NOT NULL UNIQUE,
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE INDEX pending_allocation_closures ON control.recovery_allocation_closures(goal_id)
        WHERE terminal_receipt IS NULL;
    CREATE FUNCTION control.pin_allocation_closure() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_allocation_closure'; END IF;
        IF TG_OP='UPDATE' AND (ROW(NEW.allocation_id,NEW.goal_id,NEW.transaction_id,NEW.capsule,
            NEW.intent_receipt) IS DISTINCT FROM ROW(OLD.allocation_id,OLD.goal_id,
            OLD.transaction_id,
            OLD.capsule,OLD.intent_receipt) OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_allocation_closure';
        END IF;
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'allocation_claim_closed'
            OR NEW.capsule->>'allocationId' IS DISTINCT FROM NEW.allocation_id::text
            OR NEW.capsule->>'goalId' IS DISTINCT FROM NEW.goal_id::text
            OR NEW.capsule->>'reservationHeld' IS DISTINCT FROM 'false'
            OR NEW.capsule->>'unitsCharged' IS DISTINCT FROM '1'
            OR NEW.capsule->>'reason' IS DISTINCT FROM 'acceptance_elapsed'
            OR NEW.capsule->>'closedAt' IS DISTINCT FROM NEW.capsule->>'expiresAt'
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
            RAISE EXCEPTION 'invalid_allocation_closure';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_allocation_closure BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_allocation_closures FOR EACH ROW
        EXECUTE FUNCTION control.pin_allocation_closure();
    REVOKE ALL ON control.recovery_allocation_closures FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_allocation_closure() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase spent identities or pending closure evidence on schema rollback."""
    raise RuntimeError("service_schema_downgrade_not_supported")
