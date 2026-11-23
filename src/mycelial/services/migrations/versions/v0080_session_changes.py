"""Protect bounded session relays and keep every captured job and checkpoint creation retained."""

from alembic import op

revision = "0080_session_changes"
down_revision = "0079_child_changes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add immutable session relays, sticky gaps and the archived-job replacement guard.

    Relay rows hold only the closed typed capsule and custody receipts. The relay
    trigger pins each insert to the inserting transaction and to the provider
    work enrollment's profile (ticket 47 decision 2: session records sign under
    that enrollment, no separate enrollment table), and only ever lets the
    terminal receipt be set once.

    Decision 4: ticket 31's launch, session and stop relays referenced
    ``worker_jobs(job_id)``. A checkpoint continuation replaces the task's
    current job in place (``ON CONFLICT (task_id) DO UPDATE SET job_id=...``),
    which those foreign keys refuse as soon as a captured first job exists. The
    foreign keys become triggers that keep the same guarantees without blocking
    continuation: a relay may only name the current job of its task, a captured
    job row is never deleted or truncated away, and a job identity may only be
    replaced after the old row is archived identically in ``worker_history``
    with a ``stopped`` job and a ``revoked`` session. That archive is then the
    only row the old relays name, so ``worker_history`` refuses every update,
    delete and truncate. No captured job can disappear.

    Decision 40: a checkpoint is created either by ticket 31's relay (first
    job) or by one W2 ``checkpoint_saved`` session change (continued job). The
    state-removal marker's foreign key named only the former, so a continued
    job's removal could never be retained. It becomes a guarded insert trigger
    in the same style: the marker must name exactly one creation, a ticket 31
    row or one published ``checkpoint_saved`` relay, never both. The marker
    stays immutable, and the referenced creations stay undeletable (their own
    immutability triggers) and can no longer be truncated away.
    """
    op.execute("""
    CREATE TABLE control.recovery_session_changes (
        change_id uuid PRIMARY KEY,
        ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
        family text NOT NULL
            CHECK(family IN ('worker_jobs','worker_checkpoints','decision_jobs')),
        subject uuid NOT NULL,
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        mutation_xid varchar(20) NOT NULL CHECK(mutation_xid ~ '^[0-9]{1,20}$'),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=24576),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE INDEX session_change_subject ON control.recovery_session_changes
        (family,subject,ordinal DESC);
    CREATE INDEX session_change_pending ON control.recovery_session_changes
        (family,subject,ordinal) WHERE terminal_receipt IS NULL;
    CREATE TABLE control.recovery_session_gaps (
        family text NOT NULL
            CHECK(family IN ('worker_jobs','worker_checkpoints','decision_jobs')),
        subject uuid NOT NULL,
        first_change_id uuid NOT NULL,
        PRIMARY KEY(family,subject)
    );
    CREATE UNIQUE INDEX session_gap_change ON control.recovery_session_gaps(first_change_id);

    CREATE FUNCTION control.pin_session_change() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_session_relay'; END IF;
        IF TG_OP='INSERT' AND (
            NEW.mutation_xid<>pg_current_xact_id()::text OR NEW.terminal_receipt IS NOT NULL
            OR NOT EXISTS(SELECT 1 FROM control.recovery_work_enrollment e
                WHERE e.profile_sha256=NEW.profile_sha256)
        ) THEN RAISE EXCEPTION 'session_relay_owner_required'; END IF;
        IF TG_OP='UPDATE' AND (
            to_jsonb(NEW)-'terminal_receipt' IS DISTINCT FROM to_jsonb(OLD)-'terminal_receipt'
            OR OLD.terminal_receipt IS NOT NULL OR NEW.terminal_receipt IS NULL
        ) THEN RAISE EXCEPTION 'immutable_session_relay'; END IF;
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'session_changed'
            OR NEW.capsule->'plan'->>'changeId' IS DISTINCT FROM NEW.change_id::text
            OR NEW.capsule->'plan'->>'subjectId' IS DISTINCT FROM NEW.subject::text
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM
                    NEW.intent_receipt->>'transactionId'
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256'))
        THEN RAISE EXCEPTION 'invalid_session_relay'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_session_relay BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_session_changes FOR EACH ROW
        EXECUTE FUNCTION control.pin_session_change();

    ALTER TABLE control.recovery_worker_launches
        DROP CONSTRAINT recovery_worker_launches_job_id_fkey;
    ALTER TABLE control.recovery_worker_sessions
        DROP CONSTRAINT recovery_worker_sessions_job_id_fkey;
    ALTER TABLE control.recovery_worker_stops
        DROP CONSTRAINT recovery_worker_stops_job_id_fkey;

    -- Replaces the foreign keys' insert check: a relay names its task's current job.
    CREATE FUNCTION control.require_current_worker_job() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF NOT EXISTS(SELECT 1 FROM control.worker_jobs j
            WHERE j.job_id=NEW.job_id AND j.task_id=NEW.task_id)
        THEN RAISE EXCEPTION 'worker_job_reference_required'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER worker_job_reference BEFORE INSERT ON control.recovery_worker_launches
        FOR EACH ROW EXECUTE FUNCTION control.require_current_worker_job();
    CREATE TRIGGER worker_job_reference BEFORE INSERT ON control.recovery_worker_sessions
        FOR EACH ROW EXECUTE FUNCTION control.require_current_worker_job();
    CREATE TRIGGER worker_job_reference BEFORE INSERT ON control.recovery_worker_stops
        FOR EACH ROW EXECUTE FUNCTION control.require_current_worker_job();

    -- Replaces the foreign keys' update/delete check on the referenced job row.
    CREATE FUNCTION control.retain_worker_job() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='TRUNCATE' THEN RAISE EXCEPTION 'captured_worker_job_retained'; END IF;
        IF TG_OP='DELETE' THEN
            IF EXISTS(SELECT 1 FROM control.recovery_worker_launches WHERE job_id=OLD.job_id)
                OR EXISTS(SELECT 1 FROM control.recovery_worker_sessions WHERE job_id=OLD.job_id)
                OR EXISTS(SELECT 1 FROM control.recovery_worker_stops WHERE job_id=OLD.job_id)
                OR EXISTS(SELECT 1 FROM control.recovery_session_changes
                    WHERE family='worker_jobs' AND subject=OLD.job_id)
            THEN RAISE EXCEPTION 'captured_worker_job_retained'; END IF;
            RETURN OLD;
        END IF;
        IF NEW.task_id IS DISTINCT FROM OLD.task_id THEN
            RAISE EXCEPTION 'worker_job_identity_immutable';
        END IF;
        IF NEW.job_id IS DISTINCT FROM OLD.job_id AND (
            OLD.job->>'state' IS DISTINCT FROM 'stopped'
            OR OLD.session->>'state' IS DISTINCT FROM 'revoked'
            OR OLD.session_active
            OR NOT EXISTS(SELECT 1 FROM control.worker_history h
                WHERE h.job_id=OLD.job_id AND h.task_id=OLD.task_id
                    AND h.job=OLD.job AND h.session=OLD.session))
        THEN RAISE EXCEPTION 'worker_job_replacement_unarchived'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER retain_worker_job BEFORE UPDATE OR DELETE ON control.worker_jobs
        FOR EACH ROW EXECUTE FUNCTION control.retain_worker_job();
    CREATE TRIGGER retain_worker_jobs BEFORE TRUNCATE ON control.worker_jobs
        FOR EACH STATEMENT EXECUTE FUNCTION control.retain_worker_job();

    -- After a continuation the old relays name only the archived row, so the
    -- archive is append-only: it is never updated, deleted or truncated away.
    CREATE FUNCTION control.retain_worker_history() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        RAISE EXCEPTION 'captured_worker_history_retained';
    END $$;
    CREATE TRIGGER retain_worker_history BEFORE UPDATE OR DELETE ON control.worker_history
        FOR EACH ROW EXECUTE FUNCTION control.retain_worker_history();
    CREATE TRIGGER retain_worker_histories BEFORE TRUNCATE ON control.worker_history
        FOR EACH STATEMENT EXECUTE FUNCTION control.retain_worker_history();

    ALTER TABLE control.recovery_worker_checkpoint_removals
        DROP CONSTRAINT recovery_worker_checkpoint_removals_checkpoint_id_fkey;

    -- Replaces that foreign key's insert check (decision 40): one exact creation.
    CREATE FUNCTION control.require_worker_checkpoint_creation() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE
        first_job boolean;
        continued bigint;
    BEGIN
        first_job := EXISTS(SELECT 1 FROM control.recovery_worker_checkpoints c
            WHERE c.checkpoint_id=NEW.checkpoint_id);
        SELECT count(*) INTO continued FROM control.recovery_session_changes s
            WHERE s.family='worker_checkpoints' AND s.subject=NEW.checkpoint_id;
        IF first_job AND continued<>0 THEN
            RAISE EXCEPTION 'worker_checkpoint_creation_conflict';
        END IF;
        IF NOT first_job AND (continued<>1 OR NOT EXISTS(
            SELECT 1 FROM control.recovery_session_changes s
            WHERE s.family='worker_checkpoints' AND s.subject=NEW.checkpoint_id
                AND s.capsule->'plan'->>'operation'='checkpoint_saved'
                AND s.terminal_receipt IS NOT NULL))
        THEN RAISE EXCEPTION 'worker_checkpoint_creation_required'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER worker_checkpoint_creation BEFORE INSERT
        ON control.recovery_worker_checkpoint_removals
        FOR EACH ROW EXECUTE FUNCTION control.require_worker_checkpoint_creation();

    -- Replaces the foreign key's truncate refusal on the referenced creations.
    CREATE FUNCTION control.retain_worker_checkpoint_creation() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        RAISE EXCEPTION 'captured_worker_checkpoint_retained';
    END $$;
    CREATE TRIGGER retain_worker_checkpoint_creations BEFORE TRUNCATE
        ON control.recovery_worker_checkpoints
        FOR EACH STATEMENT EXECUTE FUNCTION control.retain_worker_checkpoint_creation();
    CREATE TRIGGER retain_worker_checkpoint_creations BEFORE TRUNCATE
        ON control.recovery_session_changes
        FOR EACH STATEMENT EXECUTE FUNCTION control.retain_worker_checkpoint_creation();
    CREATE TRIGGER retain_worker_checkpoint_removals BEFORE TRUNCATE
        ON control.recovery_worker_checkpoint_removals
        FOR EACH STATEMENT EXECUTE FUNCTION control.retain_worker_checkpoint_creation();

    REVOKE ALL ON control.recovery_session_changes,control.recovery_session_gaps FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_session_change() FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.require_current_worker_job() FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.retain_worker_job() FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.retain_worker_history() FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.require_worker_checkpoint_creation() FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.retain_worker_checkpoint_creation() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase session custody evidence, a mandatory restriction's gap or a job guard."""
    raise RuntimeError("service_schema_downgrade_not_supported")
