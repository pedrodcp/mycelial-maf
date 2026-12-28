"""Retain the quarantine of captured checkpoints and any bound shortened without a record."""

from alembic import op

revision = "0086_checkpoint_limits"
down_revision = "0085_accounting_reclaim"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add the quarantine relay and the exact gap for an unrecorded shorter bound."""
    op.execute("""
    -- One relay for each recorded quarantine. A quarantine without a row here is an
    -- open gap. ``capture_gap`` stays true when the intent followed the quarantine.
    CREATE TABLE control.recovery_worker_checkpoint_quarantines (
        checkpoint_id uuid PRIMARY KEY,
        capture_gap boolean NOT NULL,
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=4096
            AND capsule->>'kind'='worker_checkpoint_quarantined'
            AND capsule->>'checkpointId'=checkpoint_id::text),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072
            AND intent_receipt->>'phase'='intent'
            AND intent_receipt->>'recordHash'=capsule->>'intentHash'),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072
            AND terminal_receipt->>'phase'='commit'
            AND terminal_receipt->>'transactionId'=intent_receipt->>'transactionId'
            AND terminal_receipt->>'bindingSha256'=intent_receipt->>'bindingSha256')
    );
    CREATE FUNCTION control.pin_worker_checkpoint_quarantine() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='INSERT' THEN
            IF NOT EXISTS(SELECT 1 FROM control.retention_quarantine q
                    WHERE q.kind='worker_checkpoints'
                        AND q.record_key=NEW.checkpoint_id::text)
                OR NOT (EXISTS(SELECT 1 FROM control.recovery_worker_checkpoints c
                        WHERE c.checkpoint_id=NEW.checkpoint_id)
                    OR EXISTS(SELECT 1 FROM control.recovery_session_changes s
                        WHERE s.family='worker_checkpoints' AND s.subject=NEW.checkpoint_id)) THEN
                RAISE EXCEPTION 'captured_checkpoint_quarantine_required';
            END IF;
            RETURN NEW;
        END IF;
        IF TG_OP<>'UPDATE'
            OR NEW.checkpoint_id IS DISTINCT FROM OLD.checkpoint_id
            OR NEW.capture_gap IS DISTINCT FROM OLD.capture_gap
            OR ROW(NEW.capsule,NEW.intent_receipt)
                IS DISTINCT FROM ROW(OLD.capsule,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt) THEN
            RAISE EXCEPTION 'immutable_worker_checkpoint_quarantine';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER pin_worker_checkpoint_quarantine BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_worker_checkpoint_quarantines FOR EACH ROW
        EXECUTE FUNCTION control.pin_worker_checkpoint_quarantine();
    CREATE TRIGGER retain_worker_checkpoint_quarantines BEFORE TRUNCATE
        ON control.recovery_worker_checkpoint_quarantines FOR EACH STATEMENT
        EXECUTE FUNCTION control.pin_worker_checkpoint_quarantine();

    -- One permanent row for each captured checkpoint whose bound changed in a
    -- transaction that holds no reserved retention floor. At most one per checkpoint.
    CREATE TABLE control.recovery_checkpoint_bound_gaps (
        checkpoint_id uuid PRIMARY KEY,
        recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    CREATE FUNCTION control.pin_checkpoint_bound_gap() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        RAISE EXCEPTION 'immutable_checkpoint_bound_gap';
    END $$;
    CREATE TRIGGER pin_checkpoint_bound_gap BEFORE UPDATE OR DELETE
        ON control.recovery_checkpoint_bound_gaps FOR EACH ROW
        EXECUTE FUNCTION control.pin_checkpoint_bound_gap();
    CREATE TRIGGER retain_checkpoint_bound_gaps BEFORE TRUNCATE
        ON control.recovery_checkpoint_bound_gaps FOR EACH STATEMENT
        EXECUTE FUNCTION control.pin_checkpoint_bound_gap();

    CREATE FUNCTION control.note_checkpoint_bound_gap() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    BEGIN
        IF EXISTS(SELECT 1 FROM control.recovery_retention_floor_operations o
                WHERE o.mutation_xid=pg_current_xact_id()::text AND NOT o.local_gap
                    AND o.intent_receipt IS NOT NULL
                    AND EXISTS(SELECT 1 FROM jsonb_array_elements(o.capsule->'floors') f
                        WHERE f->>'contentClass'='knowledge'))
            OR NOT (EXISTS(SELECT 1 FROM control.recovery_worker_checkpoints c
                    WHERE c.checkpoint_id=NEW.checkpoint_id)
                OR EXISTS(SELECT 1 FROM control.recovery_session_changes s
                    WHERE s.family='worker_checkpoints' AND s.subject=NEW.checkpoint_id)) THEN
            RETURN NULL;
        END IF;
        INSERT INTO control.recovery_checkpoint_bound_gaps(checkpoint_id)
            VALUES(NEW.checkpoint_id) ON CONFLICT(checkpoint_id) DO NOTHING;
        RETURN NULL;
    END $$;
    CREATE TRIGGER note_checkpoint_bound_gap AFTER UPDATE OF delete_by
        ON control.worker_checkpoints FOR EACH ROW
        WHEN (NEW.delete_by IS DISTINCT FROM OLD.delete_by)
        EXECUTE FUNCTION control.note_checkpoint_bound_gap();

    -- Checkpoints that an earlier schema shortened without a record. A published
    -- floor that gives the same or a shorter bound explains the change.
    INSERT INTO control.recovery_checkpoint_bound_gaps(checkpoint_id)
        SELECT c.checkpoint_id FROM control.worker_checkpoints c JOIN (
            SELECT checkpoint_id,capsule->>'deleteBy' AS bound
                FROM control.recovery_worker_checkpoints
            UNION ALL SELECT subject,capsule#>>'{after,deleteBy}'
                FROM control.recovery_session_changes
                WHERE family='worker_checkpoints'
                    AND capsule->'plan'->>'operation'='checkpoint_saved'
        ) captured USING(checkpoint_id)
        WHERE c.delete_by IS DISTINCT FROM control.retention_timestamp(captured.bound)
            AND NOT EXISTS(SELECT 1 FROM control.recovery_retention_floor_operations o
                CROSS JOIN LATERAL jsonb_array_elements(o.capsule->'floors') f
                WHERE o.terminal_receipt IS NOT NULL AND f->>'contentClass'='knowledge'
                    AND control.retention_timestamp(c.record->>'createdAt')
                        +(f->>'maximumSeconds')::bigint*interval '1 second'<=c.delete_by)
        ON CONFLICT(checkpoint_id) DO NOTHING;

    -- The runtime role cannot read the operator's floors. It may only ask whether
    -- custody can still hold a longer bound for one captured checkpoint.
    CREATE FUNCTION control.checkpoint_bound_pending(checkpoint uuid) RETURNS boolean
    LANGUAGE SQL STABLE SECURITY DEFINER SET search_path=pg_catalog,control AS $$
        SELECT EXISTS(SELECT 1 FROM control.recovery_checkpoint_bound_gaps g
                WHERE g.checkpoint_id=checkpoint)
            OR ((EXISTS(SELECT 1 FROM control.recovery_worker_checkpoints c
                    WHERE c.checkpoint_id=checkpoint)
                OR EXISTS(SELECT 1 FROM control.recovery_session_changes s
                    WHERE s.family='worker_checkpoints' AND s.subject=checkpoint))
                AND EXISTS(SELECT 1 FROM control.recovery_retention_floor_operations o
                    CROSS JOIN LATERAL jsonb_array_elements(o.capsule->'floors') f
                    WHERE o.applied_revision IS NOT NULL AND o.terminal_receipt IS NULL
                        AND NOT o.local_gap AND f->>'contentClass'='knowledge'))
    $$;

    REVOKE ALL ON control.recovery_worker_checkpoint_quarantines,
        control.recovery_checkpoint_bound_gaps FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_worker_checkpoint_quarantine(),
        control.pin_checkpoint_bound_gap(),control.note_checkpoint_bound_gap(),
        control.checkpoint_bound_pending(uuid) FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase a checkpoint restriction or its capture gap."""
    raise RuntimeError("service_schema_downgrade_not_supported")
