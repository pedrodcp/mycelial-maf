"""Protect bounded accounting relays in the transaction that changes the source."""

from alembic import op

revision = "0074_accounting_changes"
down_revision = "0073_recovery_authority"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add immutable relays and sticky uncertainty for mandatory restrictions."""
    op.execute("""
    CREATE TABLE control.recovery_accounting_changes_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        database_role name NOT NULL,
        source_uid integer NOT NULL CHECK(source_uid>=0)
    );
    CREATE TABLE control.recovery_accounting_changes (
        change_id uuid PRIMARY KEY,
        ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
        family text NOT NULL CHECK(family IN
            ('goals','work_capacity','storage_usage','publication_usage','request_allocations')),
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
    CREATE INDEX accounting_change_subject ON control.recovery_accounting_changes
        (family,subject,ordinal DESC);
    CREATE INDEX accounting_change_pending ON control.recovery_accounting_changes
        (family,subject,ordinal) WHERE terminal_receipt IS NULL;
    CREATE TABLE control.recovery_accounting_gaps (
        family text NOT NULL CHECK(family IN
            ('goals','work_capacity','storage_usage','publication_usage','request_allocations')),
        subject uuid NOT NULL,
        first_change_id uuid NOT NULL,
        PRIMARY KEY(family,subject)
    );
    CREATE UNIQUE INDEX accounting_gap_change ON control.recovery_accounting_gaps(first_change_id);
    CREATE INDEX work_held_capacity ON control.work_requests(received_at,requester_id,request_id)
        WHERE reserved;

    CREATE FUNCTION control.pin_accounting_change() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_accounting_relay'; END IF;
        IF TG_OP='INSERT' AND (
            NEW.mutation_xid<>pg_current_xact_id()::text OR NEW.terminal_receipt IS NOT NULL
            OR NOT EXISTS(SELECT 1 FROM control.recovery_accounting_changes_enrollment e
                WHERE e.profile_sha256=NEW.profile_sha256 AND e.database_role=current_user)
        ) THEN RAISE EXCEPTION 'accounting_relay_owner_required'; END IF;
        IF TG_OP='UPDATE' AND (
            to_jsonb(NEW)-'terminal_receipt' IS DISTINCT FROM to_jsonb(OLD)-'terminal_receipt'
            OR OLD.terminal_receipt IS NOT NULL OR NEW.terminal_receipt IS NULL
        ) THEN RAISE EXCEPTION 'immutable_accounting_relay'; END IF;
        IF NEW.capsule->'plan'->>'changeId' IS DISTINCT FROM NEW.change_id::text
            OR NEW.capsule->'plan'->>'subjectId' IS DISTINCT FROM NEW.subject::text
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM
                    NEW.intent_receipt->>'transactionId'
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256'))
        THEN RAISE EXCEPTION 'invalid_accounting_relay'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_accounting_relay BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_accounting_changes FOR EACH ROW
        EXECUTE FUNCTION control.pin_accounting_change();

    -- An accepted task that has already stopped keeps continuation closed.
    CREATE OR REPLACE FUNCTION control.pin_allocation_observation() RETURNS trigger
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
            OR coalesce(NEW.observation->'acceptanceObservation'->>'state'
                NOT IN ('accepted','declined','withdrawn','expired'),true)
            OR jsonb_typeof(NEW.observation->'reservationHeld') IS DISTINCT FROM 'boolean'
            OR NEW.observation->>'reservationHeld' IS DISTINCT FROM
                ((NEW.observation->'acceptanceObservation'->>'state')='accepted')::text
            OR jsonb_typeof(NEW.observation->'continuationOpen') IS DISTINCT FROM 'boolean'
            OR (NEW.observation->>'continuationOpen'='true'
                AND NEW.observation->'acceptanceObservation'->>'state' IS DISTINCT FROM 'accepted')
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
    """)
