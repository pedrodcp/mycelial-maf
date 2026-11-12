"""Retain event-source configuration under explicit original owner periods."""

from alembic import op

revision = "0030_event_configuration"
down_revision = "0029_control_backup_families"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Preserve source identity while guarding schema use, cleanup and backup copies."""
    op.execute("""
    ALTER TABLE control.event_sources ALTER COLUMN payload_schema DROP NOT NULL;
    CREATE TABLE control.event_source_retention (
        body_id uuid PRIMARY KEY,
        principal_id uuid NOT NULL, source_id varchar(256) NOT NULL,
        type_name varchar(256) NOT NULL, type_version varchar(256) NOT NULL,
        sha256 varchar(64), collected_at timestamptz, original_delete_by timestamptz,
        effective_delete_by timestamptz,
        UNIQUE(principal_id,source_id,type_name,type_version),
        FOREIGN KEY(principal_id,source_id,type_name,type_version)
            REFERENCES control.event_sources(principal_id,source_id,type_name,type_version),
        CHECK((sha256 IS NULL AND collected_at IS NULL AND original_delete_by IS NULL
            AND effective_delete_by IS NULL) OR
            (sha256 IS NOT NULL AND sha256~'^[a-f0-9]{64}$' AND collected_at IS NOT NULL
                AND original_delete_by IS NOT NULL AND effective_delete_by IS NOT NULL
                AND original_delete_by>collected_at AND effective_delete_by>collected_at
                AND effective_delete_by<=original_delete_by))
    );
    -- A fresh opaque identity is not a collection clock or an expiry grant.
    INSERT INTO control.event_source_retention(body_id,principal_id,source_id,
        type_name,type_version)
        SELECT gen_random_uuid(),s.principal_id,s.source_id,s.type_name,s.type_version
        FROM control.event_sources s;
    INSERT INTO control.retention_quarantine(kind,record_key,reason)
        SELECT 'event_configuration',r.body_id::text,'original_expiry_unknown'
        FROM control.event_source_retention r;
    UPDATE control.storage_usage SET control_bytes=control_bytes+
        (SELECT count(*)*5120 FROM control.event_source_retention) WHERE singleton;

    CREATE FUNCTION control.pin_event_configuration() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE seconds integer;
    BEGIN
        IF NEW.collected_at IS NULL OR NEW.original_delete_by IS NULL
            OR NEW.effective_delete_by IS NULL OR NEW.sha256 IS NULL THEN
            RAISE EXCEPTION 'event_configuration_unknown' USING ERRCODE='22023';
        END IF;
        SELECT p.configuration_seconds INTO seconds FROM control.retention_policy p
            WHERE p.singleton;
        IF seconds IS NULL THEN
            RAISE EXCEPTION 'configuration_retention_unconfigured' USING ERRCODE='22023';
        END IF;
        NEW.collected_at:=clock_timestamp();
        NEW.original_delete_by:=least(NEW.original_delete_by,
            NEW.collected_at+seconds*interval '1 second');
        NEW.effective_delete_by:=least(NEW.effective_delete_by,NEW.original_delete_by);
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.pin_event_configuration() FROM PUBLIC;
    CREATE TRIGGER pin_event_configuration BEFORE INSERT ON control.event_source_retention
        FOR EACH ROW EXECUTE FUNCTION control.pin_event_configuration();

    CREATE FUNCTION control.preserve_event_configuration() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        NEW.body_id:=OLD.body_id; NEW.principal_id:=OLD.principal_id;
        NEW.source_id:=OLD.source_id; NEW.type_name:=OLD.type_name;
        NEW.type_version:=OLD.type_version; NEW.sha256:=OLD.sha256;
        NEW.collected_at:=OLD.collected_at; NEW.original_delete_by:=OLD.original_delete_by;
        NEW.effective_delete_by:=CASE WHEN OLD.effective_delete_by IS NULL THEN NULL
            ELSE least(OLD.effective_delete_by,NEW.effective_delete_by) END;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.preserve_event_configuration() FROM PUBLIC;
    CREATE TRIGGER retain_event_configuration BEFORE UPDATE ON control.event_source_retention
        FOR EACH ROW EXECUTE FUNCTION control.preserve_event_configuration();

    CREATE FUNCTION control.tighten_event_configuration() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    BEGIN
        PERFORM u.singleton FROM control.storage_usage u WHERE u.singleton FOR UPDATE;
        UPDATE control.event_source_retention r SET effective_delete_by=least(r.effective_delete_by,
            r.collected_at+NEW.configuration_seconds*interval '1 second')
            WHERE r.collected_at IS NOT NULL AND r.original_delete_by IS NOT NULL
                AND r.effective_delete_by IS NOT NULL AND r.sha256 IS NOT NULL;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.tighten_event_configuration() FROM PUBLIC;
    CREATE TRIGGER persist_event_configuration_decreases AFTER UPDATE OF configuration_seconds
        ON control.retention_policy FOR EACH ROW WHEN (NEW.configuration_seconds IS NOT NULL AND
            (OLD.configuration_seconds IS NULL OR
                NEW.configuration_seconds<OLD.configuration_seconds))
        EXECUTE FUNCTION control.tighten_event_configuration();

    CREATE FUNCTION control.cleanup_expired_event_configurations(batch_limit integer DEFAULT 64)
    RETURNS TABLE(kind text,record_key text,delete_by timestamptz,removed boolean)
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE candidate record; changed integer;
    BEGIN
        IF batch_limit IS NULL OR batch_limit<1 OR batch_limit>64 THEN
            RAISE EXCEPTION 'invalid_cleanup_limit' USING ERRCODE='22023';
        END IF;
        PERFORM u.singleton FROM control.storage_usage u WHERE u.singleton FOR UPDATE;
        FOR candidate IN
            SELECT r.body_id,r.principal_id,r.source_id,r.type_name,r.type_version,
                least(r.original_delete_by,r.effective_delete_by,
                    r.collected_at+p.configuration_seconds*interval '1 second') AS expires
            FROM control.event_source_retention r JOIN control.event_sources s
                USING(principal_id,source_id,type_name,type_version)
            CROSS JOIN control.retention_policy p WHERE p.singleton
                -- An absent optional current ceiling cannot extend the known
                -- original/effective deadlines; all provenance stays mandatory.
                AND s.payload_schema IS NOT NULL
                AND r.collected_at IS NOT NULL AND r.original_delete_by IS NOT NULL
                AND r.effective_delete_by IS NOT NULL AND r.sha256 IS NOT NULL
                AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q
                    WHERE q.kind='event_configuration' AND q.record_key=r.body_id::text)
                AND least(r.original_delete_by,r.effective_delete_by,
                    r.collected_at+p.configuration_seconds*interval '1 second')<=clock_timestamp()
            ORDER BY r.body_id LIMIT batch_limit FOR UPDATE OF s
        LOOP
            UPDATE control.event_sources s SET payload_schema=NULL
                WHERE s.principal_id=candidate.principal_id AND s.source_id=candidate.source_id
                    AND s.type_name=candidate.type_name AND s.type_version=candidate.type_version
                    AND s.payload_schema IS NOT NULL;
            GET DIAGNOSTICS changed=ROW_COUNT;
            IF changed=1 THEN
                -- Source schemas were charged to control, not payload. Retaining
                -- the original logical control charge conservatively avoids an
                -- invented reclamation estimate while preserving no-replay IDs.
                PERFORM control.prove_retention_removal('event_configuration',
                    candidate.body_id::text,candidate.expires,0);
                kind:='event_configuration'; record_key:=candidate.body_id::text;
                delete_by:=candidate.expires; removed:=true; RETURN NEXT;
            END IF;
        END LOOP;
    END $$;
    REVOKE ALL ON FUNCTION control.cleanup_expired_event_configurations(integer) FROM PUBLIC;

    CREATE VIEW backup.event_source_retention WITH (security_barrier=true) AS
        SELECT r.body_id,r.principal_id,r.source_id,r.type_name,r.type_version,r.sha256,
            r.collected_at,r.original_delete_by,r.effective_delete_by
        FROM control.event_source_retention r;
    CREATE OR REPLACE VIEW backup.configuration_metadata WITH (security_barrier=true) AS
        SELECT d.body_id,d.name,d.version,d.sha256,d.kind,r.collected_at,
            r.original_delete_by,r.effective_delete_by,p.configuration_seconds,
            EXISTS(SELECT 1 FROM control.retention_quarantine q
                WHERE q.kind='configuration_body' AND q.record_key=d.body_id::text) AS quarantined
        FROM control.definitions d LEFT JOIN control.configuration_retention r USING(body_id)
            CROSS JOIN control.retention_policy p WHERE p.singleton
        UNION ALL
        SELECT r.body_id,r.type_name,r.type_version,r.sha256,'event_source'::varchar(32),
            r.collected_at,r.original_delete_by,r.effective_delete_by,p.configuration_seconds,
            EXISTS(SELECT 1 FROM control.retention_quarantine q
                WHERE q.kind='event_configuration' AND q.record_key=r.body_id::text)
        FROM control.event_source_retention r CROSS JOIN control.retention_policy p
        WHERE p.singleton;
    CREATE VIEW backup.event_source_bodies WITH (security_barrier=true) AS
        SELECT r.body_id,r.principal_id,r.source_id,r.type_name,r.type_version,s.payload_schema,
            r.sha256,r.collected_at,r.original_delete_by,
            least(r.original_delete_by,r.effective_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second') AS delete_by
        FROM control.event_source_retention r JOIN control.event_sources s
            USING(principal_id,source_id,type_name,type_version)
        CROSS JOIN control.retention_policy p CROSS JOIN control.instance i
        WHERE p.singleton AND i.singleton AND i.kind='agent'
            AND p.configuration_seconds IS NOT NULL AND s.payload_schema IS NOT NULL
            AND r.collected_at IS NOT NULL AND r.original_delete_by IS NOT NULL
            AND r.effective_delete_by IS NOT NULL AND r.sha256 IS NOT NULL
            AND least(r.original_delete_by,r.effective_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second')>statement_timestamp()
            AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q
                WHERE q.kind='event_configuration' AND q.record_key=r.body_id::text);
    REVOKE ALL ON backup.event_source_retention,backup.event_source_bodies FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never infer missing source clocks or resurrect removed configuration bodies."""
    raise RuntimeError("service_schema_downgrade_not_supported")
