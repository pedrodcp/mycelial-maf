"""Give one NOLOGIN role the only path that deletes a published capture relay."""

from alembic import op
from sqlalchemy import text

from mycelial.services.database import relay_reclaim_role
from mycelial.services.settings import ServiceFault

revision = "0082_relay_reclaim"
down_revision = "0081_delivery_changes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add the shared relay reclaim mechanism with every relay kind still refused.

    ``control.reclaim_relays`` owns the shared rules: batch bounds, the saved
    batch, the storage lock, the terminal hashes, the recorded charges and the
    tombstones. ``control.reclaim_relay_rows`` is the per-kind step that deletes
    rows. Here it refuses every kind. A family's own migration replaces it with
    one more static statement, grants ``DELETE`` on that family's table and
    relaxes that family's relay trigger, together with the family's tests. Until
    then the reclaim role can't delete any relay.

    The migrator can't create roles, so the operator provisions the owner role
    first (``operator.provision_relay_reclaim_role``).
    """
    connection = op.get_bind()
    name = relay_reclaim_role(
        connection.execute(text("SELECT current_database()::text")).scalar_one()
    )
    safe = connection.execute(
        text("""
            SELECT NOT r.rolcanlogin AND NOT r.rolsuper AND NOT r.rolcreatedb
                AND NOT r.rolcreaterole AND NOT r.rolreplication AND NOT r.rolbypassrls
                AND NOT EXISTS(SELECT FROM pg_auth_members m WHERE m.member=r.oid)
                AND pg_has_role(current_user,r.oid,'USAGE')
                AND pg_has_role(current_user,r.oid,'SET')
            FROM pg_roles r WHERE r.rolname=:name
        """),
        {"name": name},
    ).scalar_one_or_none()
    if safe is not True:
        raise ServiceFault("relay_reclaim_role_required")
    role = connection.dialect.identifier_preparer.quote(name)
    op.execute("""
    -- Revocations, retention floors, deletion publications and first retention
    -- bounds have no kind: ticket 62 never reclaims them (decisions S5 and S6).
    CREATE TYPE control.relay_kind AS ENUM (
        'accounting_change','action_change','child_change','session_change','delivery_change',
        'allocation','allocation_claim','allocation_task','allocation_closure',
        'allocation_observation','action_claim','action_observation','authority','fencing',
        'membership','consent','collection','derived_collection','file_collection',
        'file_staging','received_collection','task_derivation','work_acceptance',
        'worker_checkpoint','worker_checkpoint_removal','worker_launch','worker_session',
        'worker_stop'
    );
    CREATE TABLE control.recovery_relay_reclaim_role (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        database_role name NOT NULL
    );
    -- What each relay charged, and to which peer. The owning transaction writes it.
    CREATE TABLE control.recovery_relay_charges (
        relay_kind control.relay_kind NOT NULL,
        relay_key uuid NOT NULL,
        control_bytes integer NOT NULL CHECK(control_bytes BETWEEN 1 AND 98304),
        publisher_id uuid,
        PRIMARY KEY(relay_kind,relay_key)
    );
    -- The signed end of a closed subject. It has no body, free text or credential.
    CREATE TABLE control.recovery_relay_tombstones (
        relay_kind control.relay_kind NOT NULL,
        subject uuid NOT NULL,
        row_key uuid NOT NULL,
        head_change_key uuid NOT NULL,
        head_ordinal bigint NOT NULL,
        terminal_receipt jsonb NOT NULL CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=1024),
        facts jsonb CHECK(jsonb_typeof(facts)='object' AND octet_length(facts::text)<=512),
        sealed_xid varchar(20) NOT NULL CHECK(sealed_xid ~ '^[0-9]{1,20}$'),
        PRIMARY KEY(relay_kind,subject)
    );
    CREATE INDEX relay_tombstone_row ON control.recovery_relay_tombstones(relay_kind,row_key);
    -- The custodian accepts one open quota reservation at a time. The batch is
    -- saved before that reservation, so a restart finishes exactly this batch.
    CREATE TABLE control.recovery_relay_reclaim_batch (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        operation uuid NOT NULL,
        relay_kind control.relay_kind NOT NULL,
        relay_keys uuid[] NOT NULL CHECK(cardinality(relay_keys) BETWEEN 1 AND 64
            AND array_position(relay_keys,NULL) IS NULL),
        terminal_hashes text[] NOT NULL CHECK(array_position(terminal_hashes,NULL) IS NULL),
        CHECK(cardinality(relay_keys)=cardinality(terminal_hashes))
    );

    CREATE FUNCTION control.is_relay_reclaim() RETURNS boolean
    LANGUAGE sql STABLE SET search_path=pg_catalog,control AS $$
        SELECT EXISTS(SELECT FROM control.recovery_relay_reclaim_role
            WHERE database_role=current_user)
    $$;
    CREATE FUNCTION control.guard_relay_reclaim() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='INSERT' AND TG_TABLE_NAME='recovery_relay_tombstones'
            AND control.is_relay_reclaim() THEN RETURN NEW; END IF;
        IF TG_OP='DELETE' AND TG_TABLE_NAME='recovery_relay_charges'
            AND control.is_relay_reclaim() THEN RETURN OLD; END IF;
        RAISE EXCEPTION 'immutable_relay_reclaim';
    END $$;
    CREATE TRIGGER immutable_relay_reclaim_role BEFORE UPDATE OR DELETE
        ON control.recovery_relay_reclaim_role FOR EACH ROW
        EXECUTE FUNCTION control.guard_relay_reclaim();
    CREATE TRIGGER immutable_relay_charge BEFORE UPDATE OR DELETE
        ON control.recovery_relay_charges FOR EACH ROW
        EXECUTE FUNCTION control.guard_relay_reclaim();
    CREATE TRIGGER immutable_relay_tombstone BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_relay_tombstones FOR EACH ROW
        EXECUTE FUNCTION control.guard_relay_reclaim();
    CREATE TRIGGER immutable_relay_reclaim_batch BEFORE UPDATE
        ON control.recovery_relay_reclaim_batch FOR EACH ROW
        EXECUTE FUNCTION control.guard_relay_reclaim();
    CREATE TRIGGER retain_relay_reclaim_role BEFORE TRUNCATE
        ON control.recovery_relay_reclaim_role FOR EACH STATEMENT
        EXECUTE FUNCTION control.guard_relay_reclaim();
    CREATE TRIGGER retain_relay_charges BEFORE TRUNCATE
        ON control.recovery_relay_charges FOR EACH STATEMENT
        EXECUTE FUNCTION control.guard_relay_reclaim();
    CREATE TRIGGER retain_relay_tombstones BEFORE TRUNCATE
        ON control.recovery_relay_tombstones FOR EACH STATEMENT
        EXECUTE FUNCTION control.guard_relay_reclaim();
    CREATE TRIGGER retain_relay_reclaim_batch BEFORE TRUNCATE
        ON control.recovery_relay_reclaim_batch FOR EACH STATEMENT
        EXECUTE FUNCTION control.guard_relay_reclaim();

    -- Delete the named rows of one kind and return what each one was. A family
    -- checks here, for its own rows: gaps, unpublished earlier relays, open
    -- heads, roots, pins and its closed predicate. ``sealed`` marks the head of
    -- a closed subject. ``fixed_bytes`` is the family's relay constant, used
    -- only for a relay that predates the charge ledger.
    CREATE FUNCTION control.reclaim_relay_rows(kind control.relay_kind, keys uuid[])
    RETURNS TABLE(relay_key uuid, subject uuid, row_key uuid, relay_ordinal bigint,
        terminal_receipt jsonb, fixed_bytes integer, sealed boolean, facts jsonb)
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        RAISE EXCEPTION 'relay_kind_not_reclaimable';
    END $$;

    CREATE FUNCTION control.reclaim_relays(kind control.relay_kind, keys uuid[],
        terminal_hashes text[], refund_operation uuid)
    RETURNS TABLE(publisher_id uuid, released_bytes bigint)
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    #variable_conflict use_column
    DECLARE removed record; charged record; place integer; total bigint:=0;
        seen uuid[]:='{}'; publishers jsonb:='{}';
    BEGIN
        IF keys IS NULL OR terminal_hashes IS NULL OR refund_operation IS NULL
            OR cardinality(keys) NOT BETWEEN 1 AND 64
            OR cardinality(terminal_hashes)<>cardinality(keys)
            OR (SELECT count(DISTINCT k) FROM unnest(keys) k)<>cardinality(keys)
        THEN RAISE EXCEPTION 'invalid_relay_reclaim_batch'; END IF;
        PERFORM FROM control.storage_usage WHERE singleton FOR UPDATE;
        DELETE FROM control.recovery_relay_reclaim_batch b
            WHERE b.operation=refund_operation AND b.relay_kind=reclaim_relays.kind
                AND b.relay_keys=reclaim_relays.keys
                AND b.terminal_hashes=reclaim_relays.terminal_hashes;
        IF NOT FOUND THEN RAISE EXCEPTION 'unsaved_relay_reclaim_batch'; END IF;

        FOR removed IN SELECT * FROM control.reclaim_relay_rows(kind,keys) LOOP
            place:=array_position(keys,removed.relay_key);
            -- The row must be the one whose terminal the caller proved in custody.
            IF place IS NULL OR removed.relay_key=ANY(seen)
                OR removed.terminal_receipt IS NULL
                OR removed.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR removed.terminal_receipt->>'recordHash' IS DISTINCT FROM terminal_hashes[place]
                OR removed.fixed_bytes IS NULL OR removed.fixed_bytes NOT BETWEEN 1 AND 98304
                OR removed.sealed IS NULL
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            seen:=seen||removed.relay_key;
            DELETE FROM control.recovery_relay_charges c
                WHERE c.relay_kind=reclaim_relays.kind AND c.relay_key=removed.relay_key
                RETURNING c.control_bytes,c.publisher_id INTO charged;
            IF FOUND THEN
                total:=total+charged.control_bytes;
                IF charged.publisher_id IS NOT NULL THEN
                    publishers:=jsonb_set(publishers,ARRAY[charged.publisher_id::text],
                        to_jsonb(coalesce((publishers->>charged.publisher_id::text)::bigint,0)
                            +charged.control_bytes));
                END IF;
            ELSE
                total:=total+removed.fixed_bytes;
            END IF;
            IF removed.sealed THEN
                INSERT INTO control.recovery_relay_tombstones(relay_kind,subject,row_key,
                    head_change_key,head_ordinal,terminal_receipt,facts,sealed_xid)
                VALUES(kind,removed.subject,removed.row_key,removed.relay_key,
                    removed.relay_ordinal,removed.terminal_receipt,removed.facts,
                    pg_current_xact_id()::text);
                total:=total-2048;
            END IF;
        END LOOP;
        IF cardinality(seen)<>cardinality(keys) THEN
            RAISE EXCEPTION 'premature_relay_reclaim';
        END IF;
        IF (SELECT count(*) FROM jsonb_object_keys(publishers))>8 THEN
            RAISE EXCEPTION 'invalid_relay_reclaim_batch';
        END IF;
        RETURN QUERY SELECT NULL::uuid,total;
        RETURN QUERY SELECT p.key::uuid,p.value::bigint FROM jsonb_each_text(publishers) p
            ORDER BY 1;
    END $$;

    REVOKE ALL ON control.recovery_relay_reclaim_role,control.recovery_relay_charges,
        control.recovery_relay_tombstones,control.recovery_relay_reclaim_batch FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.reclaim_relay_rows(control.relay_kind,uuid[]),
        control.reclaim_relays(control.relay_kind,uuid[],text[],uuid) FROM PUBLIC;
    """)
    connection.execute(
        text("INSERT INTO control.recovery_relay_reclaim_role(database_role) VALUES(:name)"),
        {"name": name},
    )
    for statement in (
        f"GRANT USAGE ON SCHEMA control TO {role}",
        "GRANT SELECT ON control.recovery_relay_reclaim_role,control.recovery_relay_charges,"
        f"control.recovery_relay_tombstones,control.recovery_relay_reclaim_batch TO {role}",
        "GRANT DELETE ON control.recovery_relay_charges,"
        f"control.recovery_relay_reclaim_batch TO {role}",
        f"GRANT INSERT ON control.recovery_relay_tombstones TO {role}",
        # The storage lock needs an UPDATE right; this column can only hold true.
        f"GRANT SELECT(singleton),UPDATE(singleton) ON control.storage_usage TO {role}",
        # PostgreSQL asks a new function owner for CREATE only during the transfer.
        f"GRANT CREATE ON SCHEMA control TO {role}",
        f"ALTER FUNCTION control.reclaim_relay_rows(control.relay_kind,uuid[]) OWNER TO {role}",
        "ALTER FUNCTION control.reclaim_relays(control.relay_kind,uuid[],text[],uuid) "
        f"OWNER TO {role}",
        f"REVOKE CREATE ON SCHEMA control FROM {role}",
    ):
        connection.exec_driver_sql(statement)


def downgrade() -> None:
    """Never erase a tombstone, which is the only local proof of a closed subject."""
    raise RuntimeError("service_schema_downgrade_not_supported")
