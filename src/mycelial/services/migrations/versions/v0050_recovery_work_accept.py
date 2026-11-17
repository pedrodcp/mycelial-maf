"""Retain provider task acceptance with source-bound immutable publication evidence."""

from alembic import op

revision = "0050_recovery_work_accept"
down_revision = "0049_recovery_allocation_task"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Pin enrollment and atomic acceptance relays; grant no arbitrary rewrite privilege."""
    op.execute("""
    CREATE TABLE control.recovery_work_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 text NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$')
    );
    CREATE TABLE control.recovery_work_acceptances (
        requester_id uuid NOT NULL,
        request_id uuid NOT NULL,
        task_id uuid NOT NULL UNIQUE REFERENCES control.work_tasks(task_id),
        transaction_id uuid NOT NULL UNIQUE,
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=16384),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        PRIMARY KEY(requester_id,request_id),
        FOREIGN KEY(requester_id,request_id)
            REFERENCES control.work_requests(requester_id,request_id)
    );
    CREATE FUNCTION control.pin_work_capture() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' OR TG_TABLE_NAME='recovery_work_enrollment' THEN
            RAISE EXCEPTION 'immutable_work_capture';
        END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.requester_id,NEW.request_id,NEW.task_id,NEW.transaction_id,
                NEW.capsule,NEW.intent_receipt) IS DISTINCT FROM
            ROW(OLD.requester_id,OLD.request_id,OLD.task_id,OLD.transaction_id,
                OLD.capsule,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL AND
                NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_work_capture';
        END IF;
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'task_accepted'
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
    CREATE TRIGGER immutable_work_enrollment BEFORE UPDATE OR DELETE
        ON control.recovery_work_enrollment FOR EACH ROW
        EXECUTE FUNCTION control.pin_work_capture();
    CREATE TRIGGER immutable_work_acceptance BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_work_acceptances FOR EACH ROW
        EXECUTE FUNCTION control.pin_work_capture();
    REVOKE ALL ON control.recovery_work_enrollment,control.recovery_work_acceptances FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_work_capture() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase independently covered acceptance identities or publication obligations."""
    raise RuntimeError("service_schema_downgrade_not_supported")
