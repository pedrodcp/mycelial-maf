"""Retain trusted original lost-job stopping as a closed immutable relay kind."""

from alembic import op

revision = "0056_recovery_worker_reconcile"
down_revision = "0055_recovery_worker_return"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Extend the closed kind set without reopening any existing stop relay."""
    op.execute("""
    CREATE OR REPLACE FUNCTION control.pin_worker_stop() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN
            RAISE EXCEPTION 'immutable_worker_stop';
        END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.job_id,NEW.task_id,NEW.transaction_id,NEW.capsule,NEW.intent_receipt)
            IS DISTINCT FROM
            ROW(OLD.job_id,OLD.task_id,OLD.transaction_id,OLD.capsule,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL AND
                NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_worker_stop';
        END IF;
        IF (NEW.capsule->>'kind' IS DISTINCT FROM 'worker_stopped'
            AND NEW.capsule->>'kind' IS DISTINCT FROM 'worker_returned'
            AND NEW.capsule->>'kind' IS DISTINCT FROM 'worker_stop_reconciled')
            OR NEW.capsule->>'jobId' IS DISTINCT FROM NEW.job_id::text
            OR NEW.capsule->'taskRef'->>'taskId' IS DISTINCT FROM NEW.task_id::text
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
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
            RAISE EXCEPTION 'invalid_worker_stop';
        END IF;
        RETURN NEW;
    END $$;
    """)


def downgrade() -> None:
    """Never erase original lost-job stopping or make a dispatched job reusable."""
    raise RuntimeError("service_schema_downgrade_not_supported")
