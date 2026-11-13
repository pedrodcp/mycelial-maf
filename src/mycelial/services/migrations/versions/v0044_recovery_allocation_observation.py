"""Retain first provider observations before exposing released request capacity."""

from alembic import op

revision = "0044_recovery_allocation_observe"
down_revision = "0043_recovery_file_collection"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep first observation plans and their publication barriers immutable and bounded."""
    op.execute("""
    CREATE TABLE control.recovery_allocation_observations (
        allocation_id uuid PRIMARY KEY REFERENCES control.request_allocations(allocation_id),
        goal_id uuid NOT NULL REFERENCES control.goals(goal_id),transaction_id uuid NOT NULL UNIQUE,
        observation jsonb NOT NULL CHECK(jsonb_typeof(observation)='object'
            AND octet_length(observation::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE INDEX recovery_allocation_observations_pending
        ON control.recovery_allocation_observations(goal_id) WHERE terminal_receipt IS NULL;
    CREATE FUNCTION control.pin_allocation_observation() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_allocation_observation'; END IF;
        IF TG_OP='UPDATE' AND (ROW(NEW.allocation_id,NEW.goal_id,NEW.transaction_id,
                NEW.observation,NEW.intent_receipt) IS DISTINCT FROM ROW(OLD.allocation_id,
                OLD.goal_id,OLD.transaction_id,OLD.observation,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_allocation_observation';
        END IF;
        IF NEW.observation->>'kind' IS DISTINCT FROM 'allocation_observed'
            OR NEW.observation->>'allocationId' IS DISTINCT FROM NEW.allocation_id::text
            OR NEW.observation->>'goalId' IS DISTINCT FROM NEW.goal_id::text
            OR NEW.observation->>'intentHash' IS DISTINCT FROM repeat('0',64)
            OR NEW.observation->>'unitsCharged' IS DISTINCT FROM '1'
            OR NEW.observation->'acceptanceObservation'->>'state'
                NOT IN ('accepted','declined','withdrawn','expired')
            OR NEW.observation->>'reservationHeld' IS DISTINCT FROM
                ((NEW.observation->'acceptanceObservation'->>'state')='accepted')::text
            OR NEW.observation->>'continuationOpen' IS DISTINCT FROM
                ((NEW.observation->'acceptanceObservation'->>'state')='accepted')::text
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
            RAISE EXCEPTION 'invalid_allocation_observation';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_allocation_observation BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_allocation_observations FOR EACH ROW
        EXECUTE FUNCTION control.pin_allocation_observation();
    REVOKE ALL ON control.recovery_allocation_observations FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_allocation_observation() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase provider decisions or reopen independently captured request capacity."""
    raise RuntimeError("service_schema_downgrade_not_supported")
