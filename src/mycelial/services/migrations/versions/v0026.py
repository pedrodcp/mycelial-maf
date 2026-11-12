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


def downgrade() -> None:
    """Never discard first-collection evidence or revive expired owner configuration."""
    raise RuntimeError("service_schema_downgrade_not_supported")
