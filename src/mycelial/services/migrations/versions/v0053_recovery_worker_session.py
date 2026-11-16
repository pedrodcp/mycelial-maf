"""Retain irreversible supervisor session replacement as immutable source progress."""

from alembic import op

revision = "0053_recovery_worker_session"
down_revision = "0052_recovery_worker_launch"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Pin public session identities/generations; grant no rewrite or delete authority."""
    op.execute("""
    CREATE TABLE control.recovery_worker_sessions (
        job_id uuid NOT NULL REFERENCES control.worker_jobs(job_id),
        task_id uuid NOT NULL REFERENCES control.work_tasks(task_id),
        before_generation bigint NOT NULL CHECK(before_generation BETWEEN 1 AND 9007199254740991),
        next_session_id uuid NOT NULL UNIQUE,
        transaction_id uuid NOT NULL UNIQUE,
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=16384),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        PRIMARY KEY(job_id,before_generation)
    );
    CREATE FUNCTION control.pin_worker_session() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN
            RAISE EXCEPTION 'immutable_worker_session';
        END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.job_id,NEW.task_id,NEW.before_generation,NEW.next_session_id,
                NEW.transaction_id,NEW.capsule,NEW.intent_receipt) IS DISTINCT FROM
            ROW(OLD.job_id,OLD.task_id,OLD.before_generation,OLD.next_session_id,
                OLD.transaction_id,OLD.capsule,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL AND
                NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_worker_session';
        END IF;
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'worker_session_replaced'
            OR NEW.capsule->>'jobId' IS DISTINCT FROM NEW.job_id::text
            OR NEW.capsule->'taskRef'->>'taskId' IS DISTINCT FROM NEW.task_id::text
            OR NEW.capsule->>'beforeGeneration' IS DISTINCT FROM NEW.before_generation::text
            OR NEW.capsule->>'nextSessionId' IS DISTINCT FROM NEW.next_session_id::text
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
            RAISE EXCEPTION 'invalid_worker_session';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_worker_session BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_worker_sessions FOR EACH ROW
        EXECUTE FUNCTION control.pin_worker_session();
    REVOKE ALL ON control.recovery_worker_sessions FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_worker_session() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never reopen an independently retained spent channel or erase its identity."""
    raise RuntimeError("service_schema_downgrade_not_supported")
