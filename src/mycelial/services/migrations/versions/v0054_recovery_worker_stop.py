"""Pin genuine supervisor stop observations and their capacity release relay."""

from alembic import op

revision = "0054_recovery_worker_stop"
down_revision = "0053_recovery_worker_session"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Permit only first insertion and one-way terminal publication, never rewriting history."""
    op.execute("""
    CREATE TABLE control.recovery_worker_stops (
        job_id uuid PRIMARY KEY REFERENCES control.worker_jobs(job_id),
        task_id uuid NOT NULL UNIQUE REFERENCES control.work_tasks(task_id),
        transaction_id uuid NOT NULL UNIQUE,
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=16384),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE FUNCTION control.pin_worker_stop() RETURNS trigger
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
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'worker_stopped'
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
    CREATE TRIGGER immutable_worker_stop BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_worker_stops FOR EACH ROW EXECUTE FUNCTION control.pin_worker_stop();
    REVOKE ALL ON control.recovery_worker_stops FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_worker_stop() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase independently retained stop/release history."""
    raise RuntimeError("service_schema_downgrade_not_supported")
