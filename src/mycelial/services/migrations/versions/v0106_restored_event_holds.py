"""Refuse an event of the lost agent also when only the digests of its names came back.

The signed history keeps no name that a publisher chose, only its digest. The gate of schema
105 compared the names, so it could not know such an event again.
"""

from alembic import op

revision = "0106_restored_event_holds"
down_revision = "0105_restore_gate"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Compare the digests of the names of each new event with the held digests."""
    op.execute("""
    -- The JSON text of one string, as RFC 8785 writes it: the digest of the signed history.
    CREATE FUNCTION control.publisher_sha256(value text) RETURNS text
    LANGUAGE SQL IMMUTABLE STRICT SET search_path=pg_catalog AS $$
        SELECT encode(sha256(convert_to(to_json(value)::text,'UTF8')),'hex')
    $$;
    REVOKE ALL ON FUNCTION control.publisher_sha256(text) FROM PUBLIC;

    CREATE OR REPLACE FUNCTION control.restore_gate() RETURNS trigger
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
        -- The operator can register the publisher again under a new principal, so the
        -- principal is no part of this identity.
        IF TG_TABLE_NAME='inbox' AND EXISTS(SELECT FROM control.restored_holds h
            WHERE h.kind='event_digest' AND h.identity_sha256=control.restored_identity(
                control.publisher_sha256(fields->>'source_id'),
                control.publisher_sha256(fields->>'external_id'))) THEN
            RAISE EXCEPTION USING ERRCODE='MR001',MESSAGE='restored_identity_held';
        END IF;
        PERFORM control.require_restored_class(TG_ARGV[0]);
        RETURN NEW;
    END $$;
    """)


def downgrade() -> None:
    """Never open the gate of a restored agent by removing it."""
    raise RuntimeError("service_schema_downgrade_not_supported")
