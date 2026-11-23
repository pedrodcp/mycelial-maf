"""Protect bounded delivery relays in the transaction that changes the inbox or outbox."""

from alembic import op

revision = "0081_delivery_changes"
down_revision = "0080_session_changes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add immutable delivery relays, sticky gaps and the producer enrollment (ticket 48).

    The relay rows hold only the closed typed capsule and custody receipts.
    ``row_id`` is the SQL owning-row key (``inbox.receipt_id`` or
    ``outbox.intent_id``) and ``subject`` its v4 journal subject, so guards
    and the adoption sweep join the inbox and outbox without deriving keys.
    No ``inbox``, ``outbox``, ``delivery_usage`` or ``delivery_publishers``
    column changes (decision 3).

    The relay trigger pins each insert to the inserting transaction, the
    enrolled producer profile and the enrolled database role (decision 2), and
    only ever lets the terminal receipt be set once. Gaps and the enrollment
    are append-only: no update, delete or truncate (decisions 5 and 6 keep
    gaps sticky until ticket 49). Truncation of the relays is refused too, so
    no runtime or owner path can silently drop delivery evidence.
    """
    op.execute("""
    CREATE TABLE control.recovery_delivery_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        database_role name NOT NULL,
        source_uid integer NOT NULL CHECK(source_uid>=0)
    );
    CREATE TABLE control.recovery_delivery_changes (
        change_id uuid PRIMARY KEY,
        ordinal bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
        family text NOT NULL CHECK(family IN ('inbox','outbox')),
        subject uuid NOT NULL,
        row_id uuid NOT NULL,
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        mutation_xid varchar(20) NOT NULL CHECK(mutation_xid ~ '^[0-9]{1,20}$'),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=24576),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE INDEX delivery_change_subject ON control.recovery_delivery_changes
        (family,subject,ordinal DESC);
    CREATE INDEX delivery_change_row ON control.recovery_delivery_changes(family,row_id);
    CREATE INDEX delivery_change_pending ON control.recovery_delivery_changes
        (family,subject,ordinal) WHERE terminal_receipt IS NULL;
    CREATE TABLE control.recovery_delivery_gaps (
        family text NOT NULL CHECK(family IN ('inbox','outbox')),
        subject uuid NOT NULL,
        row_id uuid NOT NULL,
        first_change_id uuid NOT NULL,
        -- Set only for a peer-originated gap on a row that was never written
        -- (a V3 stop without an inbox row), so that principal's gap budget can
        -- be counted (decision 5).
        principal_id uuid,
        PRIMARY KEY(family,subject)
    );
    CREATE UNIQUE INDEX delivery_gap_change ON control.recovery_delivery_gaps(first_change_id);
    CREATE INDEX delivery_gap_row ON control.recovery_delivery_gaps(family,row_id);
    CREATE INDEX delivery_gap_principal ON control.recovery_delivery_gaps(principal_id)
        WHERE principal_id IS NOT NULL;

    CREATE FUNCTION control.pin_delivery_change() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_delivery_relay'; END IF;
        IF TG_OP='INSERT' AND (
            NEW.mutation_xid<>pg_current_xact_id()::text OR NEW.terminal_receipt IS NOT NULL
            OR NOT EXISTS(SELECT 1 FROM control.recovery_delivery_enrollment e
                WHERE e.profile_sha256=NEW.profile_sha256 AND e.database_role=current_user)
        ) THEN RAISE EXCEPTION 'delivery_relay_owner_required'; END IF;
        IF TG_OP='UPDATE' AND (
            to_jsonb(NEW)-'terminal_receipt' IS DISTINCT FROM to_jsonb(OLD)-'terminal_receipt'
            OR OLD.terminal_receipt IS NOT NULL OR NEW.terminal_receipt IS NULL
        ) THEN RAISE EXCEPTION 'immutable_delivery_relay'; END IF;
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'delivery_changed'
            OR NEW.capsule->'plan'->>'changeId' IS DISTINCT FROM NEW.change_id::text
            OR NEW.capsule->'plan'->>'subjectId' IS DISTINCT FROM NEW.subject::text
            OR NEW.capsule->'plan'->>'family' IS DISTINCT FROM NEW.family
            OR coalesce(NEW.capsule->'after'->>'receiptId',NEW.capsule->'after'->>'intentId')
                IS DISTINCT FROM NEW.row_id::text
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM
                    NEW.intent_receipt->>'transactionId'
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256'))
        THEN RAISE EXCEPTION 'invalid_delivery_relay'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_delivery_relay BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_delivery_changes FOR EACH ROW
        EXECUTE FUNCTION control.pin_delivery_change();

    -- Gaps and the enrollment never change once written; no table is truncated.
    CREATE FUNCTION control.retain_delivery_evidence() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        RAISE EXCEPTION 'immutable_delivery_evidence';
    END $$;
    CREATE TRIGGER immutable_delivery_gap BEFORE UPDATE OR DELETE
        ON control.recovery_delivery_gaps FOR EACH ROW
        EXECUTE FUNCTION control.retain_delivery_evidence();
    CREATE TRIGGER immutable_delivery_enrollment BEFORE UPDATE OR DELETE
        ON control.recovery_delivery_enrollment FOR EACH ROW
        EXECUTE FUNCTION control.retain_delivery_evidence();
    CREATE TRIGGER retain_delivery_relays BEFORE TRUNCATE
        ON control.recovery_delivery_changes FOR EACH STATEMENT
        EXECUTE FUNCTION control.retain_delivery_evidence();
    CREATE TRIGGER retain_delivery_gaps BEFORE TRUNCATE
        ON control.recovery_delivery_gaps FOR EACH STATEMENT
        EXECUTE FUNCTION control.retain_delivery_evidence();
    CREATE TRIGGER retain_delivery_enrollment BEFORE TRUNCATE
        ON control.recovery_delivery_enrollment FOR EACH STATEMENT
        EXECUTE FUNCTION control.retain_delivery_evidence();
    """)


def downgrade() -> None:
    """Never erase delivery custody evidence or a mandatory restriction's gap."""
    raise RuntimeError("service_schema_downgrade_not_supported")
