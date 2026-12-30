"""Keep an agent that was rebuilt from a restore closed until an operator opens a class.

An agent without a ``restore_state`` row has no gate: each trigger returns at once.
"""

from alembic import op

from mycelial.services.control_backup_v105 import HOLDS

revision = "0105_restore_gate"
down_revision = "0104_deletion_coverage"
branch_labels = None
depends_on = None

# Each entry: table, class, event, condition, and the identities that must be new.
# One identity is one column, or the columns of one natural key joined by a comma.
_NEW = "INSERT"
GATES: tuple[tuple[str, str, str, str, tuple[str, ...]], ...] = (
    ("definitions", "configure", _NEW, "", ()),
    ("definition_activations", "configure", _NEW, "", ("activation_id",)),
    ("goals", "goals", _NEW, "", ("goal_id",)),
    ("goal_evaluations", "goals", _NEW, "", ()),
    ("goal_renewals", "goals", _NEW, "", ()),
    ("approvals", "goals", _NEW, "", ("approval_id", "action_id")),
    ("artifacts", "goals", _NEW, "", ("artifact_id",)),
    (
        "inbox",
        "exchange",
        _NEW,
        "NEW.channel='event'",
        ("receipt_id", "principal_id,channel,source_id,external_id"),
    ),
    ("outbox", "exchange", _NEW, "", ("intent_id",)),
    ("work_requests", "exchange", _NEW, "", ("requester_id,request_id",)),
    ("work_tasks", "exchange", _NEW, "", ("task_id",)),
    ("disclosure_offers", "exchange", _NEW, "", ("receipt_id", "sender_id,action_id")),
    ("worker_jobs", "execute", _NEW, "", ("job_id",)),
    (
        "worker_jobs",
        "execute",
        "UPDATE",
        "(NEW.job->>'generation') IS DISTINCT FROM (OLD.job->>'generation') "
        "OR (NEW.job->>'state'='running' AND OLD.job->>'state' IS DISTINCT FROM 'running')",
        (),
    ),
    ("decision_jobs", "execute", _NEW, "", ()),
    ("disclosure_decisions", "disclose", _NEW, "", ("disclosure_id", "action_id")),
    ("disclosure_sends", "disclose", _NEW, "", ("action_id",)),
    (
        "disclosure_sends",
        "disclose",
        "UPDATE",
        "NEW.claim_id IS NOT NULL AND NEW.claim_id IS DISTINCT FROM OLD.claim_id",
        (),
    ),
    ("configuration_claims", "disclose", _NEW, "", ("claim_id", "action_id")),
    ("work_searches", "delegate", _NEW, "", ()),
    ("work_attempts", "delegate", _NEW, "", ("action_id", "request_id")),
    ("request_allocations", "delegate", _NEW, "", ("allocation_id", "request_id")),
    (
        "request_allocations",
        "delegate",
        "UPDATE",
        "NEW.continuation_open AND NOT OLD.continuation_open",
        (),
    ),
    ("broker_actions", "external", _NEW, "", ("action_id",)),
    (
        "broker_actions",
        "external",
        "UPDATE",
        "NEW.claim_id IS NOT NULL AND NEW.claim_id IS DISTINCT FROM OLD.claim_id",
        (),
    ),
)


def upgrade() -> None:
    """Create the gate closed. The runtime role can read it and close it, never open it."""
    op.execute("""
    CREATE TABLE control.restore_state (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        restore_id uuid UNIQUE NOT NULL,
        backup_id uuid NOT NULL,
        closed_epoch bigint NOT NULL CHECK(closed_epoch>=1),
        head_sequence bigint NOT NULL CHECK(head_sequence>=0),
        head_sha256 varchar(64) NOT NULL CHECK(head_sha256 ~ '^[0-9a-f]{64}$'),
        projection_sha256 varchar(64) NOT NULL CHECK(projection_sha256 ~ '^[0-9a-f]{64}$'),
        restored_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    CREATE TABLE control.restored_holds (
        kind varchar(64) NOT NULL CHECK(kind ~ '^[a-z][a-z_]{0,63}$'),
        identity_sha256 varchar(64) NOT NULL CHECK(identity_sha256 ~ '^[0-9a-f]{64}$'),
        PRIMARY KEY(kind,identity_sha256)
    );
    CREATE INDEX restored_holds_identity ON control.restored_holds(identity_sha256);
    CREATE TABLE control.restore_enablements (
        class varchar(16) PRIMARY KEY CHECK(class IN
            ('configure','goals','exchange','execute','disclose','delegate','external')),
        revision bigint NOT NULL CHECK(revision>=1),
        enabled boolean NOT NULL,
        epoch bigint NOT NULL CHECK(epoch>=2),
        head_sequence bigint NOT NULL CHECK(head_sequence>=0),
        head_sha256 varchar(64) NOT NULL CHECK(head_sha256 ~ '^[0-9a-f]{64}$'),
        policy_activation_id uuid,
        evidence_sha256 varchar(64) NOT NULL CHECK(evidence_sha256 ~ '^[0-9a-f]{64}$'),
        starts_at timestamptz NOT NULL,
        ends_at timestamptz NOT NULL,
        changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        CHECK(ends_at>starts_at AND ends_at<=starts_at+interval '30 days'),
        CHECK(class='configure' OR policy_activation_id IS NOT NULL)
    );
    REVOKE ALL ON control.restore_state,control.restored_holds,control.restore_enablements
        FROM PUBLIC;

    CREATE FUNCTION control.restore_class_needs(wanted text) RETURNS text[]
    LANGUAGE SQL IMMUTABLE STRICT SET search_path=pg_catalog AS $$
        SELECT CASE wanted
            WHEN 'configure' THEN ARRAY['configure']
            WHEN 'goals' THEN ARRAY['configure','goals']
            WHEN 'external' THEN ARRAY['configure','external','goals']
            WHEN 'execute' THEN ARRAY['configure','execute','goals']
            WHEN 'exchange' THEN ARRAY['configure','exchange','goals']
            WHEN 'disclose' THEN ARRAY['configure','disclose','exchange','goals']
            WHEN 'delegate' THEN
                ARRAY['configure','delegate','disclose','exchange','execute','goals']
        END
    $$;

    -- The shared lock makes a disable wait for this transaction, and stops each later one.
    CREATE FUNCTION control.require_restored_class(wanted text) RETURNS void
    LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
    DECLARE needs text[] := control.restore_class_needs(wanted); open_classes integer;
    BEGIN
        IF NOT EXISTS(SELECT FROM control.restore_state) THEN RETURN; END IF;
        WITH held AS (
            SELECT e.enabled,e.starts_at,e.ends_at FROM control.restore_enablements e
            WHERE e.class=ANY(needs) ORDER BY e.class FOR SHARE
        ) SELECT count(*) INTO open_classes FROM held
          WHERE enabled AND clock_timestamp()>=starts_at AND clock_timestamp()<ends_at;
        IF needs IS NULL OR open_classes<>cardinality(needs) THEN
            RAISE EXCEPTION USING ERRCODE='MR002',MESSAGE='restored_operation_not_enabled';
        END IF;
    END $$;

    CREATE FUNCTION control.restored_identity(VARIADIC parts text[]) RETURNS text
    LANGUAGE SQL IMMUTABLE STRICT SET search_path=pg_catalog AS $$
        SELECT encode(sha256(convert_to(to_jsonb(parts)::text,'UTF8')),'hex')
    $$;

    CREATE FUNCTION control.restore_gate() RETURNS trigger
    LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
    DECLARE place integer; name text; parts text[]; fields jsonb;
    BEGIN
        IF NOT EXISTS(SELECT FROM control.restore_state) THEN RETURN NEW; END IF;
        fields := to_jsonb(NEW);
        FOR place IN 1..TG_NARGS-1 LOOP
            parts := ARRAY[]::text[];
            FOREACH name IN ARRAY string_to_array(TG_ARGV[place],',') LOOP
                parts := parts || (fields->>name);
            END LOOP;
            IF EXISTS(SELECT FROM control.restored_holds h
                WHERE h.identity_sha256=control.restored_identity(VARIADIC parts)) THEN
                RAISE EXCEPTION USING ERRCODE='MR001',MESSAGE='restored_identity_held';
            END IF;
        END LOOP;
        PERFORM control.require_restored_class(TG_ARGV[0]);
        RETURN NEW;
    END $$;

    -- A runtime check can only close a class. Opening one is an operator transaction.
    CREATE FUNCTION control.close_restored_class(wanted text) RETURNS boolean
    LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path=pg_catalog AS $$
    BEGIN
        UPDATE control.restore_enablements SET enabled=false,revision=revision+1,
            changed_at=clock_timestamp() WHERE class=wanted AND enabled;
        RETURN FOUND;
    END $$;
    REVOKE ALL ON FUNCTION control.restore_class_needs(text),
        control.require_restored_class(text),control.restored_identity(text[]),
        control.restore_gate(),control.close_restored_class(text) FROM PUBLIC;
    """)
    connection = op.get_bind()
    for number, (table, name, event, condition, identities) in enumerate(GATES):
        arguments = ",".join(f"'{value}'" for value in (name, *identities))
        when = f" WHEN ({condition})" if condition else ""
        connection.exec_driver_sql(
            f"CREATE TRIGGER restore_gate_{number:02d} BEFORE {event} ON control.{table} "
            f"FOR EACH ROW{when} EXECUTE FUNCTION control.restore_gate({arguments})"
        )
    connection.exec_driver_sql(HOLDS.view_sql())
    connection.exec_driver_sql(f"REVOKE ALL ON backup.{HOLDS.name} FROM PUBLIC")
    # A present exporter reads each classified view; it must not fail on the new one.
    op.execute("""
    DO $$ DECLARE reader name; BEGIN
        FOR reader IN SELECT r.rolname FROM pg_class c
            CROSS JOIN LATERAL aclexplode(c.relacl) a JOIN pg_roles r ON r.oid=a.grantee
            WHERE c.oid='backup.instance'::regclass AND a.privilege_type='SELECT'
                AND a.grantee<>c.relowner
        LOOP EXECUTE format('GRANT SELECT ON backup.restored_holds TO %I',reader); END LOOP;
    END $$
    """)


def downgrade() -> None:
    """Never open the gate of a restored agent by removing it."""
    raise RuntimeError("service_schema_downgrade_not_supported")
