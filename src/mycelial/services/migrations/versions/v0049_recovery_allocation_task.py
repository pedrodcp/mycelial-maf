"""Retain monotonic accepted-task accounting transitions before capacity reuse."""

from alembic import op

revision = "0049_recovery_allocation_task"
down_revision = "0048_recovery_membership"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Pin source CAS, typed task proof and independent publication in one immutable relay."""
    op.execute("""
    CREATE TABLE control.recovery_allocation_tasks (
        transaction_id uuid PRIMARY KEY,
        allocation_id uuid NOT NULL REFERENCES control.request_allocations(allocation_id),
        goal_id uuid NOT NULL REFERENCES control.goals(goal_id),
        before_revision bigint NOT NULL CHECK(before_revision BETWEEN 1 AND 9007199254740991),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        UNIQUE(allocation_id,before_revision)
    );
    CREATE INDEX recovery_allocation_tasks_goal ON control.recovery_allocation_tasks(goal_id);
    CREATE FUNCTION control.pin_allocation_task() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_allocation_task'; END IF;
        IF TG_OP='UPDATE' AND (ROW(NEW.transaction_id,NEW.allocation_id,NEW.goal_id,
                NEW.before_revision,NEW.capsule,NEW.intent_receipt)
            IS DISTINCT FROM ROW(OLD.transaction_id,OLD.allocation_id,OLD.goal_id,
                OLD.before_revision,OLD.capsule,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_allocation_task';
        END IF;
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'allocation_task_reconciled'
            OR NEW.capsule->>'allocationId' IS DISTINCT FROM NEW.allocation_id::text
            OR NEW.capsule->>'goalId' IS DISTINCT FROM NEW.goal_id::text
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM repeat('0',64)
            OR NEW.capsule->>'beforeAllocationRevision' IS DISTINCT FROM NEW.before_revision::text
            OR NEW.capsule->>'afterAllocationRevision'
                IS DISTINCT FROM (NEW.before_revision+1)::text
            OR NEW.capsule->>'unitsCharged' IS DISTINCT FROM '1'
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.intent_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
                OR NEW.terminal_receipt->>'bindingSha256'
                    IS DISTINCT FROM NEW.intent_receipt->>'bindingSha256'
                OR NEW.terminal_receipt->'authorityRef' IS DISTINCT FROM
                    NEW.intent_receipt->'authorityRef'
                OR NEW.terminal_receipt->>'streamId'
                    IS DISTINCT FROM NEW.intent_receipt->>'streamId'
                OR NEW.terminal_receipt->>'epoch'
                    IS DISTINCT FROM NEW.intent_receipt->>'epoch')) THEN
            RAISE EXCEPTION 'invalid_allocation_task';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_allocation_task BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_allocation_tasks FOR EACH ROW
        EXECUTE FUNCTION control.pin_allocation_task();
    REVOKE ALL ON control.recovery_allocation_tasks FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_allocation_task() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never reopen settled work or erase pending task-accounting evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
