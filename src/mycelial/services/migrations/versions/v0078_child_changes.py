"""Protect bounded child-task relays in the transaction that changes the source."""

from alembic import op

revision = "0078_child_changes"
down_revision = "0077_retention_metadata"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add immutable child relays and sticky uncertainty for mandatory restrictions.

    The relay rows hold only the closed typed capsule and custody receipts. The
    trigger pins each insert to the enrolled producer role and the inserting
    transaction, and only ever lets the terminal receipt be set once.
    """
    op.execute("""
    CREATE TABLE control.recovery_child_changes_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        database_role name NOT NULL,
        source_uid integer NOT NULL CHECK(source_uid>=0)
    );
    CREATE TABLE control.recovery_child_changes (
        change_id uuid PRIMARY KEY,
        ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
        family text NOT NULL CHECK(family IN ('work_attempts','work_tasks','goal_work')),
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
    CREATE INDEX child_change_subject ON control.recovery_child_changes
        (family,subject,ordinal DESC);
    CREATE INDEX child_change_pending ON control.recovery_child_changes
        (family,subject,ordinal) WHERE terminal_receipt IS NULL;
    CREATE TABLE control.recovery_child_gaps (
        family text NOT NULL CHECK(family IN ('work_attempts','work_tasks','goal_work')),
        subject uuid NOT NULL,
        first_change_id uuid NOT NULL,
        -- Set only for a peer-originated gap on a subject without an owning row,
        -- so that requester's gap budget can be counted (review S-1).
        requester_id uuid,
        PRIMARY KEY(family,subject)
    );
    CREATE UNIQUE INDEX child_gap_change ON control.recovery_child_gaps(first_change_id);
    CREATE INDEX child_gap_requester ON control.recovery_child_gaps(requester_id)
        WHERE requester_id IS NOT NULL;

    CREATE FUNCTION control.pin_child_change() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_child_relay'; END IF;
        IF TG_OP='INSERT' AND (
            NEW.mutation_xid<>pg_current_xact_id()::text OR NEW.terminal_receipt IS NOT NULL
            OR NOT EXISTS(SELECT 1 FROM control.recovery_child_changes_enrollment e
                WHERE e.profile_sha256=NEW.profile_sha256 AND e.database_role=current_user)
        ) THEN RAISE EXCEPTION 'child_relay_owner_required'; END IF;
        IF TG_OP='UPDATE' AND (
            to_jsonb(NEW)-'terminal_receipt' IS DISTINCT FROM to_jsonb(OLD)-'terminal_receipt'
            OR OLD.terminal_receipt IS NOT NULL OR NEW.terminal_receipt IS NULL
        ) THEN RAISE EXCEPTION 'immutable_child_relay'; END IF;
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'child_changed'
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
        THEN RAISE EXCEPTION 'invalid_child_relay'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_child_relay BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_child_changes FOR EACH ROW
        EXECUTE FUNCTION control.pin_child_change();
    """)


def downgrade() -> None:
    """Never erase child-task custody evidence or a mandatory restriction's gap."""
    raise RuntimeError("service_schema_downgrade_not_supported")
