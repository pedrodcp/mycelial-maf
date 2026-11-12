"""Bound configuration bodies without inventing clocks for legacy definitions."""

from alembic import op

revision = "0026_configuration_retention"
down_revision = "0025_expiry_cleanup"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Require explicit operator configuration and preserve monotonic deadline pins."""
    op.execute("""
    ALTER TABLE control.retention_policy ADD COLUMN configuration_seconds integer
        CHECK(configuration_seconds>0);
    CREATE TABLE control.configuration_retention (
        body_id uuid PRIMARY KEY REFERENCES control.definitions(body_id),
        collected_at timestamptz NOT NULL,
        original_delete_by timestamptz NOT NULL,
        effective_delete_by timestamptz NOT NULL,
        CHECK(original_delete_by>collected_at),
        CHECK(effective_delete_by>collected_at AND effective_delete_by<=original_delete_by)
    );
    WITH added AS (
        INSERT INTO control.retention_quarantine(kind,record_key,reason)
            SELECT 'configuration_body',body_id::text,'original_expiry_unknown'
            FROM control.definitions
            ON CONFLICT(kind,record_key) DO NOTHING RETURNING 1
    ) UPDATE control.storage_usage SET control_bytes=control_bytes+
        (SELECT count(*)*1024 FROM added) WHERE singleton;

    CREATE FUNCTION control.pin_configuration_insert() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE seconds integer;
    BEGIN
        SELECT configuration_seconds INTO seconds FROM control.retention_policy WHERE singleton;
        IF seconds IS NULL THEN
            RAISE EXCEPTION 'configuration_retention_unconfigured' USING ERRCODE='22023';
        END IF;
        NEW.collected_at:=clock_timestamp();
        NEW.original_delete_by:=least(NEW.original_delete_by,
            NEW.collected_at+seconds*interval '1 second');
        NEW.effective_delete_by:=least(NEW.effective_delete_by,NEW.original_delete_by);
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.pin_configuration_insert() FROM PUBLIC;
    CREATE TRIGGER pin_configuration BEFORE INSERT ON control.configuration_retention
        FOR EACH ROW EXECUTE FUNCTION control.pin_configuration_insert();

    CREATE FUNCTION control.preserve_configuration_clock() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        NEW.collected_at:=OLD.collected_at;
        NEW.original_delete_by:=OLD.original_delete_by;
        NEW.effective_delete_by:=least(OLD.effective_delete_by,NEW.effective_delete_by);
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.preserve_configuration_clock() FROM PUBLIC;
    CREATE TRIGGER retain_configuration_clock BEFORE UPDATE ON control.configuration_retention
        FOR EACH ROW EXECUTE FUNCTION control.preserve_configuration_clock();

    CREATE FUNCTION control.tighten_configuration_policy() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    BEGIN
        PERFORM singleton FROM control.storage_usage WHERE singleton FOR UPDATE;
        UPDATE control.configuration_retention SET effective_delete_by=least(effective_delete_by,
            collected_at+NEW.configuration_seconds*interval '1 second');
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.tighten_configuration_policy() FROM PUBLIC;
    CREATE TRIGGER persist_configuration_decreases AFTER UPDATE OF configuration_seconds
        ON control.retention_policy FOR EACH ROW
        WHEN (NEW.configuration_seconds IS NOT NULL AND
            (OLD.configuration_seconds IS NULL OR
                NEW.configuration_seconds<OLD.configuration_seconds))
        EXECUTE FUNCTION control.tighten_configuration_policy();
    """)

    op.execute("""
    CREATE FUNCTION control.cleanup_expired_configurations(batch_limit integer DEFAULT 64)
    RETURNS TABLE(kind text,record_key text,delete_by timestamptz,removed boolean)
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE candidate record; changed integer;
    BEGIN
        IF batch_limit IS NULL OR batch_limit<1 OR batch_limit>64 THEN
            RAISE EXCEPTION 'invalid_cleanup_limit' USING ERRCODE='22023';
        END IF;
        PERFORM u.singleton FROM control.storage_usage u WHERE u.singleton FOR UPDATE;
        -- Identity and original/effective clocks survive deletion. Unknown legacy
        -- definitions have no bound row, or retain an explicit quarantine marker.
        -- An absent current period supplies no new ceiling. LEAST still enforces
        -- the required, already-known original/effective bounds checked below.
        FOR candidate IN
            SELECT r.body_id,least(r.original_delete_by,r.effective_delete_by,
                r.collected_at+p.configuration_seconds*interval '1 second') AS expires,
                control.retention_json_bytes(b.registration) AS byte_count
            FROM control.configuration_retention r
            JOIN control.definitions d ON d.body_id=r.body_id
            JOIN payload.definition_bodies b ON b.body_id=r.body_id
            CROSS JOIN control.retention_policy p
            WHERE p.singleton
                AND r.collected_at IS NOT NULL AND r.original_delete_by IS NOT NULL
                AND r.effective_delete_by IS NOT NULL
                AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q
                    WHERE q.kind='configuration_body' AND q.record_key=r.body_id::text)
                AND least(r.original_delete_by,r.effective_delete_by,
                    r.collected_at+p.configuration_seconds*interval '1 second')<=clock_timestamp()
            ORDER BY r.body_id LIMIT batch_limit FOR UPDATE OF b
        LOOP
            DELETE FROM payload.definition_bodies b WHERE b.body_id=candidate.body_id;
            GET DIAGNOSTICS changed=ROW_COUNT;
            IF changed=1 THEN
                PERFORM control.prove_retention_removal('configuration_body',
                    candidate.body_id::text,candidate.expires,candidate.byte_count);
                kind:='configuration_body'; record_key:=candidate.body_id::text;
                delete_by:=candidate.expires; removed:=true; RETURN NEXT;
            END IF;
        END LOOP;
    END $$;
    REVOKE ALL ON FUNCTION control.cleanup_expired_configurations(integer) FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard first-collection evidence or revive expired owner configuration."""
    raise RuntimeError("service_schema_downgrade_not_supported")
