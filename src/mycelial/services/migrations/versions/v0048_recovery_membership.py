"""Couple network membership revisions, commands and events to immutable recovery relays."""

from alembic import op

revision = "0048_recovery_membership"
down_revision = "0047_recovery_action_observe"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep capture progress source-local and reject uncoupled active-epoch writes."""
    op.execute("""
    CREATE TABLE control.recovery_membership_enrollment (
        singleton boolean PRIMARY KEY CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        database_role name NOT NULL,
        source_uid integer NOT NULL CHECK(source_uid>=0)
    );
    CREATE TABLE control.recovery_membership_changes (
        agent_id uuid NOT NULL REFERENCES control.memberships(agent_id),
        after_revision bigint NOT NULL CHECK(after_revision BETWEEN 2 AND 9007199254740991),
        actor_id uuid NOT NULL,
        command_id uuid NOT NULL,
        event_id uuid UNIQUE NOT NULL REFERENCES control.membership_change_events(event_id),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        PRIMARY KEY(agent_id,after_revision),
        UNIQUE(actor_id,command_id),
        FOREIGN KEY(actor_id,command_id) REFERENCES control.commands(principal_id,command_id)
            DEFERRABLE INITIALLY DEFERRED
    );
    CREATE FUNCTION control.membership_relay_record(cap jsonb) RETURNS jsonb
    LANGUAGE SQL STABLE SET search_path=pg_catalog,control AS $$
        SELECT jsonb_build_object(
            'networkId',(SELECT instance_id::text FROM control.instance WHERE singleton),
            'agentId',cap->>'agentId','ownerId',cap->>'ownerId',
            'principalId',cap->>'memberPrincipalId','state',cap->>'afterState',
            'revision',(cap->>'afterRevision')::bigint,'changedAt',cap->>'changedAt',
            'changedByPrincipalId',cap->>'actorPrincipalId')
    $$;
    CREATE FUNCTION control.pin_membership_relay() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE actual control.memberships%ROWTYPE;
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_membership_relay'; END IF;
        IF TG_OP='UPDATE' AND (ROW(NEW.agent_id,NEW.after_revision,NEW.actor_id,NEW.command_id,
                    NEW.event_id,NEW.capsule,NEW.intent_receipt)
                IS DISTINCT FROM ROW(OLD.agent_id,OLD.after_revision,OLD.actor_id,OLD.command_id,
                    OLD.event_id,OLD.capsule,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_membership_relay';
        END IF;
        SELECT * INTO actual FROM control.memberships WHERE agent_id=NEW.agent_id;
        IF actual.record IS DISTINCT FROM control.membership_relay_record(NEW.capsule)
            OR NEW.capsule->>'kind' IS DISTINCT FROM 'membership_changed'
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM repeat('0',64)
            OR NEW.capsule->>'agentId' IS DISTINCT FROM NEW.agent_id::text
            OR NEW.capsule->>'actorPrincipalId' IS DISTINCT FROM NEW.actor_id::text
            OR NEW.capsule->>'commandId' IS DISTINCT FROM NEW.command_id::text
            OR NEW.capsule->>'eventId' IS DISTINCT FROM NEW.event_id::text
            OR (NEW.capsule->>'afterRevision')::bigint IS DISTINCT FROM NEW.after_revision
            OR (NEW.capsule->>'beforeRevision')::bigint IS DISTINCT FROM NEW.after_revision-1
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR EXISTS(SELECT 1 FROM control.recovery_membership_changes p
                WHERE p.agent_id=NEW.agent_id AND p.after_revision=NEW.after_revision-1
                    AND p.terminal_receipt IS NULL)
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId'
                    IS DISTINCT FROM NEW.intent_receipt->>'transactionId'
                OR NEW.terminal_receipt->>'bindingSha256'
                    IS DISTINCT FROM NEW.intent_receipt->>'bindingSha256'
                OR NEW.terminal_receipt->'authorityRef'
                    IS DISTINCT FROM NEW.intent_receipt->'authorityRef'
                OR NEW.terminal_receipt->>'streamId'
                    IS DISTINCT FROM NEW.intent_receipt->>'streamId'
                OR NEW.terminal_receipt->>'epoch'
                    IS DISTINCT FROM NEW.intent_receipt->>'epoch')) THEN
            RAISE EXCEPTION 'invalid_membership_relay';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_membership_relay BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_membership_changes
        FOR EACH ROW EXECUTE FUNCTION control.pin_membership_relay();

    CREATE FUNCTION control.require_membership_relay() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF NOT EXISTS(SELECT 1 FROM control.instance WHERE singleton AND kind='network')
        THEN RETURN NEW; END IF;
        IF NOT EXISTS(SELECT 1 FROM control.recovery_membership_enrollment WHERE singleton)
        THEN RETURN NEW; END IF;
        -- Bind scalar authority to the same closed record used by live queries.
        IF ROW(NEW.agent_id::text,NEW.principal_id::text,NEW.owner_id::text,
                NEW.network_id::text,NEW.state,NEW.revision)
            IS DISTINCT FROM ROW(NEW.record->>'agentId',NEW.record->>'principalId',
                NEW.record->>'ownerId',NEW.record->>'networkId',NEW.record->>'state',
                (NEW.record->>'revision')::bigint)
            OR NEW.network_id IS DISTINCT FROM
                (SELECT instance_id FROM control.instance WHERE singleton) THEN
            RAISE EXCEPTION 'membership_capture_pending';
        END IF;
        -- Requested enrollment is unusable authority. Only explicit management
        -- changes may grant, suspend, resume or remove a membership.
        IF TG_OP='INSERT' AND NEW.state='requested' AND NEW.revision=1 THEN RETURN NEW; END IF;
        IF TG_OP<>'UPDATE' THEN RAISE EXCEPTION 'membership_capture_pending'; END IF;
        -- Historical evidence cannot become a new grant. In particular, neither
        -- a rewind nor a scalar-only rewrite may reuse an old published relay.
        IF NEW.revision IS DISTINCT FROM OLD.revision+1
            OR ROW(NEW.agent_id,NEW.principal_id,NEW.owner_id,NEW.network_id)
                IS DISTINCT FROM ROW(OLD.agent_id,OLD.principal_id,OLD.owner_id,OLD.network_id)
            OR NOT ((OLD.state='requested' AND NEW.state IN ('approved','removed'))
                OR (OLD.state='approved' AND NEW.state IN ('suspended','removed'))
                OR (OLD.state='suspended' AND NEW.state IN ('approved','removed'))) THEN
            RAISE EXCEPTION 'membership_capture_pending';
        END IF;
        IF NOT EXISTS(
            SELECT 1 FROM control.recovery_membership_changes r JOIN control.commands c
                ON c.principal_id=r.actor_id AND c.command_id=r.command_id
            WHERE r.agent_id=NEW.agent_id AND r.after_revision=NEW.revision
                AND (r.capsule->>'beforeRevision')::bigint=OLD.revision
                AND r.capsule->>'beforeState'=OLD.state
                AND r.capsule->>'beforeChangedAt'=OLD.record->>'changedAt'
                AND c.body_sha256=r.capsule->>'ledgerBindingSha256'
                AND control.membership_relay_record(r.capsule)=NEW.record
        ) THEN RAISE EXCEPTION 'membership_capture_pending'; END IF;
        RETURN NEW;
    END $$;
    CREATE CONSTRAINT TRIGGER require_membership_capture AFTER INSERT OR UPDATE
        ON control.memberships DEFERRABLE INITIALLY DEFERRED
        FOR EACH ROW EXECUTE FUNCTION control.require_membership_relay();
    REVOKE ALL ON control.recovery_membership_enrollment,control.recovery_membership_changes
        FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.membership_relay_record(jsonb),control.pin_membership_relay(),
        control.require_membership_relay() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard enrollment or reopen captured membership revisions."""
    raise RuntimeError("service_schema_downgrade_not_supported")
