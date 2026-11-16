"""Pin exact owner-grant consumption beside atomic provider task acceptance."""

from alembic import op

revision = "0051_recovery_approved_work"
down_revision = "0050_recovery_work_accept"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Preserve old relays; never allow another task to claim the same consumed grant."""
    op.execute("""
    ALTER TABLE control.recovery_work_acceptances ADD COLUMN approval_id uuid
        UNIQUE REFERENCES control.approvals(approval_id);
    CREATE OR REPLACE FUNCTION control.pin_work_capture() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' OR TG_TABLE_NAME='recovery_work_enrollment' THEN
            RAISE EXCEPTION 'immutable_work_capture';
        END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.requester_id,NEW.request_id,NEW.task_id,NEW.transaction_id,NEW.approval_id,
                NEW.capsule,NEW.intent_receipt) IS DISTINCT FROM
            ROW(OLD.requester_id,OLD.request_id,OLD.task_id,OLD.transaction_id,OLD.approval_id,
                OLD.capsule,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL AND
                NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_work_capture';
        END IF;
        IF (NEW.capsule->>'kind' IS DISTINCT FROM 'task_accepted'
            AND NEW.capsule->>'kind' IS DISTINCT FROM 'approved_task_accepted')
            OR (NEW.capsule->>'kind'='task_accepted' AND NEW.approval_id IS NOT NULL)
            OR (NEW.capsule->>'kind'='approved_task_accepted' AND (
                NEW.approval_id IS NULL
                OR NEW.capsule->'approval'->>'approvalId'
                    IS DISTINCT FROM NEW.approval_id::text))
            OR NEW.capsule->>'requesterAgentId' IS DISTINCT FROM NEW.requester_id::text
            OR NEW.capsule->>'requestId' IS DISTINCT FROM NEW.request_id::text
            OR NEW.capsule->'taskRef'->>'taskId' IS DISTINCT FROM NEW.task_id::text
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
            OR NEW.capsule->>'pendingReservationHeld' IS DISTINCT FROM 'true'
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
            RAISE EXCEPTION 'invalid_work_capture';
        END IF;
        RETURN NEW;
    END $$;
    """)


def downgrade() -> None:
    """Never remove independently retained approval/task identity constraints."""
    raise RuntimeError("service_schema_downgrade_not_supported")
