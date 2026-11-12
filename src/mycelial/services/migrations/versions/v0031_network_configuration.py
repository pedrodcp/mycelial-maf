"""Preserve original-owner and receiver clocks for network capability copies."""

from alembic import op

revision = "0031_network_configuration"
down_revision = "0030_event_configuration"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Quarantine unbound legacy bodies and prohibit resetting an existing copy clock."""
    op.execute("""
    CREATE TABLE control.network_configuration_retention (
        body_id uuid PRIMARY KEY,
        agent_id uuid NOT NULL, name text NOT NULL, version text NOT NULL,
        sha256 varchar(64) NOT NULL,
        source_owner_id uuid, recipient_principal_id uuid,
        publisher_principal_id uuid REFERENCES control.principals(principal_id),
        source_collected_at timestamptz, source_original_delete_by timestamptz,
        collected_at timestamptz, original_delete_by timestamptz,
        effective_delete_by timestamptz,
        UNIQUE(agent_id,name,version,sha256),
        FOREIGN KEY(agent_id,name,version,sha256)
            REFERENCES control.capabilities(agent_id,name,version,sha256),
        CHECK((source_owner_id IS NULL AND recipient_principal_id IS NULL
            AND publisher_principal_id IS NULL
            AND source_collected_at IS NULL AND source_original_delete_by IS NULL
            AND collected_at IS NULL AND original_delete_by IS NULL
            AND effective_delete_by IS NULL) OR
            (source_owner_id IS NOT NULL AND recipient_principal_id IS NOT NULL
            AND publisher_principal_id IS NOT NULL
            AND source_collected_at IS NOT NULL AND source_original_delete_by IS NOT NULL
            AND collected_at IS NOT NULL AND original_delete_by IS NOT NULL
            AND effective_delete_by IS NOT NULL
            AND source_original_delete_by>source_collected_at
            AND original_delete_by>collected_at
            AND effective_delete_by>source_collected_at
            AND effective_delete_by<=original_delete_by
            AND effective_delete_by<=source_original_delete_by))
    );
    INSERT INTO control.network_configuration_retention(body_id,agent_id,name,version,sha256)
        SELECT gen_random_uuid(),agent_id,name,version,sha256 FROM control.capabilities;
    INSERT INTO control.retention_quarantine(kind,record_key,reason)
        SELECT 'network_configuration',body_id::text,'original_expiry_unknown'
        FROM control.network_configuration_retention;
    UPDATE control.storage_usage SET control_bytes=control_bytes+
        (SELECT count(*)*1024 FROM control.network_configuration_retention) WHERE singleton;
    CREATE TABLE control.network_configuration_commands (
        command_id uuid PRIMARY KEY, principal_id uuid NOT NULL REFERENCES control.principals,
        request_sha256 varchar(64) NOT NULL CHECK(request_sha256~'^[a-f0-9]{64}$')
    );
    CREATE FUNCTION control.pin_network_configuration() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE seconds integer;
    BEGIN
        SELECT configuration_seconds INTO seconds FROM control.retention_policy WHERE singleton;
        IF seconds IS NULL OR NEW.source_collected_at IS NULL
            OR NEW.source_original_delete_by IS NULL OR NEW.effective_delete_by IS NULL THEN
            RAISE EXCEPTION 'configuration_retention_unconfigured' USING ERRCODE='22023';
        END IF;
        NEW.collected_at:=clock_timestamp();
        NEW.original_delete_by:=least(NEW.original_delete_by,
            NEW.collected_at+seconds*interval '1 second',NEW.source_original_delete_by);
        NEW.effective_delete_by:=least(NEW.effective_delete_by,NEW.original_delete_by);
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.pin_network_configuration() FROM PUBLIC;
    CREATE TRIGGER pin_network_configuration BEFORE INSERT
        ON control.network_configuration_retention FOR EACH ROW
        EXECUTE FUNCTION control.pin_network_configuration();
    CREATE FUNCTION control.preserve_network_configuration() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        NEW.body_id:=OLD.body_id; NEW.agent_id:=OLD.agent_id;
        NEW.name:=OLD.name; NEW.version:=OLD.version; NEW.sha256:=OLD.sha256;
        NEW.source_owner_id:=OLD.source_owner_id;
        NEW.recipient_principal_id:=OLD.recipient_principal_id;
        NEW.publisher_principal_id:=OLD.publisher_principal_id;
        NEW.source_collected_at:=OLD.source_collected_at;
        NEW.source_original_delete_by:=OLD.source_original_delete_by;
        NEW.collected_at:=OLD.collected_at; NEW.original_delete_by:=OLD.original_delete_by;
        NEW.effective_delete_by:=CASE WHEN OLD.effective_delete_by IS NULL THEN NULL
            ELSE least(OLD.effective_delete_by,NEW.effective_delete_by) END;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.preserve_network_configuration() FROM PUBLIC;
    CREATE TRIGGER retain_network_configuration BEFORE UPDATE
        ON control.network_configuration_retention FOR EACH ROW
        EXECUTE FUNCTION control.preserve_network_configuration();
    CREATE FUNCTION control.tighten_network_configuration() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    BEGIN
        PERFORM singleton FROM control.storage_usage WHERE singleton FOR UPDATE;
        UPDATE control.network_configuration_retention SET effective_delete_by=
            least(effective_delete_by,collected_at+NEW.configuration_seconds*interval '1 second')
            WHERE collected_at IS NOT NULL;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.tighten_network_configuration() FROM PUBLIC;
    CREATE TRIGGER persist_network_configuration_decreases AFTER UPDATE OF configuration_seconds
        ON control.retention_policy FOR EACH ROW WHEN (NEW.configuration_seconds IS NOT NULL
            AND (OLD.configuration_seconds IS NULL
                OR NEW.configuration_seconds<OLD.configuration_seconds))
        EXECUTE FUNCTION control.tighten_network_configuration();
    CREATE FUNCTION control.cleanup_expired_network_configurations(batch_limit integer DEFAULT 64)
    RETURNS TABLE(kind text,record_key text,delete_by timestamptz,removed boolean)
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control,payload AS $$
    DECLARE candidate record; changed integer;
    BEGIN
        IF batch_limit IS NULL OR batch_limit<1 OR batch_limit>64 THEN
            RAISE EXCEPTION 'invalid_cleanup_batch' USING ERRCODE='22023';
        END IF;
        PERFORM singleton FROM control.storage_usage WHERE singleton FOR UPDATE;
        FOR candidate IN SELECT r.body_id,r.agent_id,r.name,r.version,r.sha256,
            r.publisher_principal_id,
            b.logical_bytes AS byte_count,
            least(r.effective_delete_by,r.original_delete_by,r.source_original_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second') AS expires
            FROM control.network_configuration_retention r
            JOIN payload.capability_bodies b USING(agent_id,name,version,sha256)
            CROSS JOIN control.retention_policy p WHERE p.singleton
                -- Unsetting the current period cannot extend an already pinned
                -- source/receiver deadline. No missing source bound is inferred.
                AND r.source_owner_id IS NOT NULL AND r.recipient_principal_id IS NOT NULL
                AND r.publisher_principal_id IS NOT NULL AND r.source_collected_at IS NOT NULL
                AND r.source_original_delete_by IS NOT NULL AND r.collected_at IS NOT NULL
                AND r.original_delete_by IS NOT NULL AND r.effective_delete_by IS NOT NULL
                AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q
                    WHERE q.kind='network_configuration' AND q.record_key=r.body_id::text)
                AND least(r.effective_delete_by,r.original_delete_by,r.source_original_delete_by,
                    r.collected_at+p.configuration_seconds*interval '1 second')<=clock_timestamp()
            ORDER BY r.body_id LIMIT batch_limit FOR UPDATE OF b
        LOOP
            DELETE FROM payload.capability_bodies b WHERE b.agent_id=candidate.agent_id
                AND b.name=candidate.name AND b.version=candidate.version
                AND b.sha256=candidate.sha256;
            GET DIAGNOSTICS changed=ROW_COUNT;
            IF changed=1 THEN
                -- Reclaim only the principal charged at original publication.
                -- Missing/inconsistent accounting aborts the entire removal;
                -- neither mutable membership nor the network recipient is a
                -- substitute publisher, and counters must never be clamped.
                UPDATE control.publication_usage
                    SET payload_bytes=payload_bytes-candidate.byte_count
                    WHERE principal_id=candidate.publisher_principal_id
                        AND payload_bytes>=candidate.byte_count;
                IF NOT FOUND THEN
                    RAISE EXCEPTION 'publication_accounting_unavailable' USING ERRCODE='54000';
                END IF;
                PERFORM control.prove_retention_removal('network_configuration',
                    candidate.body_id::text,candidate.expires,candidate.byte_count);
                kind:='network_configuration'; record_key:=candidate.body_id::text;
                delete_by:=candidate.expires; removed:=true; RETURN NEXT;
            END IF;
        END LOOP;
    END $$;
    REVOKE ALL ON FUNCTION control.cleanup_expired_network_configurations(integer) FROM PUBLIC;
    """)
    op.execute("""
    -- Minimal provenance and command fences are safe control metadata. They
    -- confer no permission to export the separately retained capability body.
    CREATE VIEW backup.network_configuration_retention WITH (security_barrier=true) AS
        SELECT body_id,agent_id,name,version,sha256,source_owner_id,recipient_principal_id,
            publisher_principal_id,
            source_collected_at,source_original_delete_by,collected_at,original_delete_by,
            effective_delete_by FROM control.network_configuration_retention;
    CREATE VIEW backup.network_configuration_commands WITH (security_barrier=true) AS
        SELECT command_id,principal_id,request_sha256 FROM control.network_configuration_commands;
    REVOKE ALL ON backup.network_configuration_retention,
        backup.network_configuration_commands FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never remove original-owner evidence or rebind unknown legacy configuration."""
    raise RuntimeError("service_schema_downgrade_not_supported")
