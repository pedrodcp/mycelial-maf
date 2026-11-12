"""Retain immutable expiry lineage, deletion observations and provenance quarantine."""

from alembic import op

revision = "0024_retention"
down_revision = "0023_performance"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Seed only known first-collection metadata and keep runtime DDL unavailable."""
    op.execute("""
    CREATE TABLE control.retained_contents (
        content_id uuid PRIMARY KEY REFERENCES control.origin_contents(artifact_id),
        content_class varchar(16) NOT NULL CHECK(content_class IN ('input','result','knowledge')),
        collected_at timestamptz NOT NULL, delete_by timestamptz NOT NULL,
        source_ids uuid[] NOT NULL CHECK(cardinality(source_ids)<=63),
        metadata_sha256 varchar(64) NOT NULL,
        CHECK(delete_by>collected_at)
    );
    CREATE TABLE control.retention_quarantine (
        kind varchar(64) NOT NULL, record_key varchar(256) NOT NULL,
        reason varchar(64) NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        PRIMARY KEY(kind,record_key)
    );
    CREATE TABLE control.retention_bindings (
        kind varchar(64) NOT NULL, record_key varchar(256) NOT NULL,
        content_ids uuid[] NOT NULL CHECK(cardinality(content_ids) BETWEEN 1 AND 64),
        delete_by timestamptz NOT NULL, PRIMARY KEY(kind,record_key)
    );
    CREATE TABLE control.retention_policy (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        input_seconds integer NOT NULL CHECK(input_seconds>0),
        result_seconds integer NOT NULL CHECK(result_seconds>0),
        knowledge_seconds integer NOT NULL CHECK(knowledge_seconds>0),
        history_seconds integer NOT NULL CHECK(history_seconds>0)
    );
    INSERT INTO control.retention_policy VALUES(true,86400,604800,604800,2592000);
    CREATE TABLE control.deletion_reports (
        report_id uuid PRIMARY KEY, artifact_id uuid NOT NULL UNIQUE,
        record jsonb NOT NULL, attempts integer NOT NULL CHECK(attempts>0)
    );
    CREATE TABLE control.retention_health (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        checked_at timestamptz, observing_since timestamptz NOT NULL DEFAULT clock_timestamp(),
        state varchar(32) NOT NULL DEFAULT 'not_checked',
        cleaned bigint NOT NULL DEFAULT 0, failures integer NOT NULL DEFAULT 0,
        quarantined integer NOT NULL DEFAULT 0, pending integer NOT NULL DEFAULT 0,
        pending_truncated boolean NOT NULL DEFAULT false,
        cursor_kind varchar(64) NOT NULL DEFAULT '', cursor_key varchar(256) NOT NULL DEFAULT ''
    );
    INSERT INTO control.retention_health DEFAULT VALUES;
    CREATE FUNCTION control.record_retained_origin() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE local_agent uuid; inserted integer;
    BEGIN
        SELECT instance_id INTO STRICT local_agent FROM control.instance;
        INSERT INTO control.retained_contents
        SELECT NEW.artifact_id,coalesce(NEW.metadata->>'contentClass','input'),
            (NEW.metadata->'retention'->>'collectedAt')::timestamptz,
            (NEW.metadata->'retention'->>'deleteBy')::timestamptz,
            ARRAY(SELECT DISTINCT (x->>'artifactId')::uuid
                FROM jsonb_array_elements(NEW.metadata->'retention'->'originRefs') x
                WHERE x->>'authorityAgentId'=local_agent::text
                  AND x->>'artifactId'<>NEW.artifact_id::text), c.metadata_sha256
        FROM control.origin_contents c WHERE c.artifact_id=NEW.artifact_id
        ON CONFLICT (content_id) DO NOTHING;
        GET DIAGNOSTICS inserted=ROW_COUNT;
        IF inserted=1 THEN
            UPDATE control.storage_usage SET control_bytes=control_bytes+3072
                WHERE singleton AND control_bytes+3072<=130023424;
            IF NOT FOUND THEN RAISE EXCEPTION 'retention_capacity' USING ERRCODE='54000'; END IF;
        END IF;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.record_retained_origin() FROM PUBLIC;
    CREATE TRIGGER origin_retention AFTER INSERT ON payload.origin_contents
        FOR EACH ROW EXECUTE FUNCTION control.record_retained_origin();
    INSERT INTO control.retained_contents
    SELECT p.artifact_id,coalesce(p.metadata->>'contentClass','input'),
        (p.metadata->'retention'->>'collectedAt')::timestamptz,
        (p.metadata->'retention'->>'deleteBy')::timestamptz,
        ARRAY(SELECT DISTINCT (x->>'artifactId')::uuid
            FROM jsonb_array_elements(p.metadata->'retention'->'originRefs') x
            WHERE x->>'authorityAgentId'=i.instance_id::text
              AND x->>'artifactId'<>p.artifact_id::text), c.metadata_sha256
    FROM payload.origin_contents p JOIN control.origin_contents c USING(artifact_id)
    CROSS JOIN control.instance i;
    UPDATE control.storage_usage SET control_bytes=control_bytes+
        (SELECT count(*)*3072 FROM control.retained_contents)+4096 WHERE singleton;
    DO $$ BEGIN
        IF EXISTS(SELECT 1 FROM control.storage_usage WHERE control_bytes>130023424)
        THEN RAISE EXCEPTION 'retention_capacity' USING ERRCODE='54000'; END IF;
    END $$;
    CREATE FUNCTION control.retention_bound(id uuid) RETURNS timestamptz
    LANGUAGE SQL STABLE SET search_path=pg_catalog,control AS $$
        WITH own AS (SELECT ARRAY[id]||source_ids AS ids FROM control.retained_contents
            WHERE content_id=id), retained AS (
            SELECT r.*,o.metadata_sha256 AS expected FROM own
            CROSS JOIN unnest(own.ids) AS wanted(content_id)
            JOIN control.retained_contents r ON r.content_id=wanted.content_id
            JOIN control.origin_contents o ON o.artifact_id=r.content_id)
        SELECT CASE WHEN count(*)=(SELECT cardinality(ids) FROM own)
            AND bool_and(metadata_sha256=expected) THEN min(least(delete_by,
                collected_at+(CASE content_class WHEN 'input' THEN p.input_seconds
                WHEN 'result' THEN p.result_seconds ELSE p.knowledge_seconds END)
                *interval '1 second')) ELSE NULL END
        FROM retained CROSS JOIN control.retention_policy p
    $$;
    REVOKE ALL ON FUNCTION control.retention_bound(uuid) FROM PUBLIC;
    INSERT INTO control.retention_quarantine(kind,record_key,reason)
        SELECT 'broker_action',p.action_id::text,'unbound_legacy_content'
        FROM payload.broker_actions p;
    INSERT INTO control.retention_quarantine(kind,record_key,reason)
        SELECT 'plan_body',p.attempt_id::text,'unbound_legacy_content'
        FROM payload.plan_bodies p;
    -- Old mutable due_at is not a collection clock. New intents receive an
    -- independent server timestamp; legacy raw bodies remain quarantined.
    ALTER TABLE control.broker_actions ADD COLUMN receipt jsonb;
    ALTER TABLE control.broker_actions ADD COLUMN response_status smallint
        CHECK(response_status BETWEEN 100 AND 599);
    ALTER TABLE control.outbox ADD COLUMN collected_at timestamptz;
    ALTER TABLE control.outbox ALTER COLUMN collected_at SET DEFAULT clock_timestamp();
    ALTER TABLE payload.deliveries ALTER COLUMN body DROP NOT NULL;
    INSERT INTO control.retention_quarantine(kind,record_key,reason)
        SELECT 'delivery',p.id::text,'unbound_legacy_content'
        FROM payload.deliveries p LEFT JOIN control.inbox i ON i.receipt_id=p.id
        LEFT JOIN control.event_sources s ON s.principal_id=i.principal_id
            AND s.source_id=i.source_id AND s.type_name=p.body->'typeRef'->>'name'
            AND s.type_version=p.body->'typeRef'->>'version'
        WHERE (i.channel='event' AND NOT coalesce(
            (s.payload_schema ? 'enum') OR (s.payload_schema ? 'const'),false))
            OR (coalesce(i.channel,'message')='message' AND
                p.body->>'kind' NOT IN ('task.cancel','work.withdraw'));

    """)

    op.execute("""
-- Inputs retain their first actual local receipt. Legacy deferred inputs use the
-- authenticated request receipt conservatively; no clock starts at migration.
ALTER TABLE control.work_tasks ADD COLUMN input_collected_at timestamptz;
UPDATE control.work_tasks t SET input_collected_at=r.received_at
FROM control.work_requests r
WHERE r.requester_id=t.requester_id AND r.request_id=t.request_id AND t.input_received;

CREATE TABLE control.worker_result_retention (
    task_id uuid PRIMARY KEY REFERENCES control.work_tasks(task_id),
    created_at timestamptz NOT NULL,
    delete_by timestamptz NOT NULL,
    source_ids uuid[] NOT NULL DEFAULT '{}' CHECK(cardinality(source_ids)<=64),
    CHECK(delete_by>created_at)
);
-- Legacy results need an authenticated completion timestamp and exact retained
-- result identity/digest. Everything else remains inaccessible and quarantined.
INSERT INTO control.worker_result_retention(task_id,created_at,delete_by)
SELECT r.task_id,
       (t.record->'executionObservation'->>'observedAt')::timestamptz,
       LEAST(j.delete_by,
             (t.record->'executionObservation'->>'observedAt')::timestamptz
             +interval '7 days')
FROM payload.worker_results r
JOIN control.work_tasks t USING(task_id)
JOIN control.worker_jobs j USING(task_id)
WHERE t.record->'executionObservation'->>'state'='completed'
  AND t.record->'resultRef'->>'artifactId'=j.result_id::text
  AND t.record->'resultRef'->>'sha256'=encode(sha256(r.content),'hex')
  AND (t.record->'executionObservation'->>'observedAt')::timestamptz<j.delete_by
  AND j.job->'inputRefs'='[]'::jsonb
  AND NOT EXISTS(SELECT 1 FROM control.broker_actions a WHERE a.task_id=t.task_id);
ALTER TABLE control.worker_checkpoints ADD COLUMN source_ids uuid[] NOT NULL DEFAULT '{}'
    CHECK(cardinality(source_ids)<=64);
INSERT INTO control.retention_quarantine(kind,record_key,reason)
    SELECT 'worker_checkpoints',c.checkpoint_id::text,'unbound_legacy_content'
    FROM control.worker_checkpoints c WHERE EXISTS(
        SELECT 1 FROM control.broker_actions a WHERE a.task_id=c.task_id)
        OR NOT EXISTS(SELECT 1 FROM control.worker_jobs j WHERE j.job_id=c.job_id
            AND j.task_id=c.task_id AND j.job->'inputRefs'='[]'::jsonb
            UNION ALL SELECT 1 FROM control.worker_history h WHERE h.job_id=c.job_id
            AND h.task_id=c.task_id AND h.job->'inputRefs'='[]'::jsonb);
ALTER TABLE control.performance_samples ALTER COLUMN record DROP NOT NULL;

    INSERT INTO control.retention_quarantine(kind,record_key,reason)
        SELECT 'worker_results',p.task_id::text,'retention_unknown'
        FROM payload.worker_results p LEFT JOIN control.worker_result_retention r USING(task_id)
        WHERE r.task_id IS NULL;
    UPDATE control.storage_usage SET control_bytes=control_bytes+
        (SELECT count(*)*1024 FROM control.retention_quarantine)+
        (SELECT count(*)*1024 FROM control.worker_result_retention)+
        (SELECT count(*)*32 FROM control.work_tasks)+
        (SELECT count(*)*32 FROM control.worker_checkpoints) WHERE singleton;
    DO $$ BEGIN
        IF EXISTS(SELECT 1 FROM control.storage_usage WHERE control_bytes>130023424)
        THEN RAISE EXCEPTION 'retention_capacity' USING ERRCODE='54000'; END IF;
    END $$;
    """)


def downgrade() -> None:
    """Never erase deletion history or let missing data reset an absolute clock."""
    raise RuntimeError("service_schema_downgrade_not_supported")
