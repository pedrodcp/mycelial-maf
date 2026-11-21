"""Bind local authority mutations to immutable revocation relays."""

from alembic import op

revision = "0073_recovery_authority"
down_revision = "0072_recovery_record_removal"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Protect capture progress and allow authenticated restrictive gaps."""
    op.execute("""
    CREATE TABLE control.recovery_authority_enrollment (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        database_role name NOT NULL,
        source_uid integer NOT NULL CHECK(source_uid>=0)
    );
    CREATE TABLE control.recovery_authority_outbox (
        change_id uuid PRIMARY KEY,
        topic text NOT NULL CHECK(topic IN ('membership_observations','policy','limits')),
        subject uuid NOT NULL,
        sequence bigint NOT NULL CHECK(sequence BETWEEN 1 AND 9007199254740991),
        profile_sha256 varchar(64) NOT NULL CHECK(profile_sha256 ~ '^[0-9a-f]{64}$'),
        mutation_xid varchar(20) NOT NULL CHECK(mutation_xid ~ '^[0-9]{1,20}$'),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072),
        UNIQUE(topic,subject,sequence)
    );
    CREATE INDEX authority_pending_by_subject ON control.recovery_authority_outbox
        (topic,subject,sequence) WHERE terminal_receipt IS NULL;

    ALTER TABLE control.membership_observations
        ADD COLUMN recovery_sequence bigint NOT NULL DEFAULT 0
            CHECK(recovery_sequence BETWEEN 0 AND 9007199254740991),
        ADD COLUMN recovery_gap boolean NOT NULL DEFAULT false,
        ADD COLUMN recovery_hold boolean NOT NULL DEFAULT false,
        ADD COLUMN recovery_hold_revision bigint
            CHECK(recovery_hold_revision BETWEEN 0 AND 9007199254740991),
        ADD COLUMN recovery_hold_state text CHECK(recovery_hold_state IN
            ('unknown','requested','approved','suspended','removed')),
        ADD COLUMN recovery_hold_conflict bigint
            CHECK(recovery_hold_conflict BETWEEN -1 AND recovery_hold_revision),
        ADD COLUMN recovery_hold_expires_at timestamptz,
        ADD CHECK(recovery_hold=(recovery_hold_revision IS NOT NULL)
            AND recovery_hold=(recovery_hold_state IS NOT NULL)
            AND recovery_hold=(recovery_hold_conflict IS NOT NULL)
            AND (recovery_hold OR recovery_hold_expires_at IS NULL));
    CREATE INDEX authority_restrictive_observations ON control.membership_observations(agent_id)
        WHERE recovery_gap OR recovery_hold;
    CREATE INDEX authority_expiring_holds ON control.membership_observations
        (recovery_hold_expires_at,agent_id) WHERE recovery_hold AND NOT recovery_gap
            AND recovery_hold_expires_at IS NOT NULL;
    ALTER TABLE control.activation_slots
        ADD COLUMN recovery_sequence bigint NOT NULL DEFAULT 0
            CHECK(recovery_sequence BETWEEN 0 AND 9007199254740991),
        ADD COLUMN recovery_gap boolean NOT NULL DEFAULT false,
        ADD COLUMN recovery_gap_change_id uuid,
        ADD COLUMN recovery_gap_body_sha256 varchar(64)
            CHECK(recovery_gap_body_sha256 ~ '^[0-9a-f]{64}$'),
        ADD CHECK(recovery_gap=(recovery_gap_change_id IS NOT NULL)
            AND recovery_gap=(recovery_gap_body_sha256 IS NOT NULL));

    CREATE FUNCTION control.pin_authority_relay() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_authority_relay'; END IF;
        IF TG_OP='INSERT' AND (
            NEW.mutation_xid<>pg_current_xact_id()::text OR NEW.terminal_receipt IS NOT NULL
            OR NOT EXISTS(SELECT 1 FROM control.recovery_authority_enrollment e
                WHERE e.profile_sha256=NEW.profile_sha256 AND e.database_role=current_user)
        ) THEN RAISE EXCEPTION 'authority_relay_owner_required'; END IF;
        IF TG_OP='UPDATE' AND (
            to_jsonb(NEW)-'terminal_receipt' IS DISTINCT FROM to_jsonb(OLD)-'terminal_receipt'
            OR OLD.terminal_receipt IS NOT NULL
        ) THEN RAISE EXCEPTION 'immutable_authority_relay'; END IF;
        IF NEW.capsule->>'changeId' IS DISTINCT FROM NEW.change_id::text
            OR NEW.capsule->>'agentId' IS DISTINCT FROM NEW.subject::text
            OR NEW.capsule->>'sequence' IS DISTINCT FROM NEW.sequence::text
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM
                    NEW.intent_receipt->>'transactionId'
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256'))
        THEN RAISE EXCEPTION 'invalid_authority_relay'; END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_authority_relay BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_authority_outbox FOR EACH ROW
        EXECUTE FUNCTION control.pin_authority_relay();

    CREATE FUNCTION control.guard_authority_observation() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE before_state jsonb; after_state jsonb; previous_sequence bigint:=0;
    BEGIN
        IF TG_OP='UPDATE' THEN
            IF NEW.agent_id<>OLD.agent_id OR (OLD.recovery_gap AND NOT NEW.recovery_gap) THEN
                RAISE EXCEPTION 'immutable_authority_observation';
            END IF;
            before_state:=jsonb_build_object('revision',OLD.revision,'state',OLD.state,
                'blocked',OLD.blocked,'conflictRevision',OLD.conflict_revision,
                'reasonCode',OLD.reason_code);
            previous_sequence:=OLD.recovery_sequence;
            IF OLD.recovery_hold AND NOT NEW.recovery_hold AND (
                NOT NEW.blocked OR (
                    NOT NEW.recovery_gap AND (
                        NEW.recovery_sequence=previous_sequence
                        OR NEW.revision<OLD.recovery_hold_revision
                        OR NEW.conflict_revision<OLD.recovery_hold_conflict
                        OR (OLD.recovery_hold_state='removed' AND NEW.state<>'removed')
                        OR (NEW.revision=OLD.recovery_hold_revision
                            AND NEW.state<>OLD.recovery_hold_state
                            AND NEW.conflict_revision<OLD.recovery_hold_revision)
                    )
                )
            ) THEN RAISE EXCEPTION 'authority_observation_hold_requires_denial'; END IF;
            IF OLD.recovery_hold AND NEW.recovery_hold AND (
                NEW.recovery_hold_revision<OLD.recovery_hold_revision
                OR NEW.recovery_hold_conflict<OLD.recovery_hold_conflict
                OR (OLD.recovery_hold_expires_at IS NOT NULL AND
                    (NEW.recovery_hold_expires_at IS NULL
                     OR NEW.recovery_hold_expires_at>OLD.recovery_hold_expires_at))
                OR (OLD.recovery_hold_expires_at IS NULL AND
                    NEW.recovery_hold_expires_at IS NOT NULL AND
                    ROW(NEW.recovery_hold_revision,NEW.recovery_hold_state,NEW.recovery_hold_conflict)
                    IS NOT DISTINCT FROM ROW(OLD.recovery_hold_revision,OLD.recovery_hold_state,
                        OLD.recovery_hold_conflict))
                OR (OLD.recovery_hold_state='removed' AND NEW.recovery_hold_state<>'removed')
                OR (NEW.recovery_hold_revision=OLD.recovery_hold_revision
                    AND NEW.recovery_hold_state<>OLD.recovery_hold_state
                    AND NEW.recovery_hold_conflict<OLD.recovery_hold_revision)
            ) THEN RAISE EXCEPTION 'authority_observation_hold_regressed'; END IF;
        END IF;
        after_state:=jsonb_build_object('revision',NEW.revision,'state',NEW.state,
            'blocked',NEW.blocked,'conflictRevision',NEW.conflict_revision,
            'reasonCode',NEW.reason_code);
        IF NEW.recovery_gap THEN
            IF NOT NEW.blocked OR NEW.recovery_sequence<>previous_sequence OR
                (TG_OP='UPDATE' AND (NEW.revision<OLD.revision OR
                    NEW.conflict_revision<OLD.conflict_revision OR
                    (OLD.state='removed' AND NEW.state<>'removed'))) THEN
                RAISE EXCEPTION 'invalid_authority_observation_gap';
            END IF;
            RETURN NULL;
        END IF;
        IF NEW.recovery_sequence=previous_sequence AND before_state=after_state THEN
            RETURN NULL;  -- Poll activation and heartbeat clocks do not change the floor.
        END IF;
        IF NEW.recovery_sequence=0 AND NOT EXISTS(
            SELECT 1 FROM control.recovery_authority_enrollment
        ) THEN RETURN NULL; END IF;
        IF NEW.recovery_sequence<>previous_sequence+1 OR NOT EXISTS(
            SELECT 1 FROM control.recovery_authority_outbox r
                WHERE r.topic='membership_observations' AND r.subject=NEW.agent_id
                    AND r.sequence=NEW.recovery_sequence
                    AND r.mutation_xid=pg_current_xact_id()::text
                    AND r.capsule->>'kind'='membership_observed'
                    AND r.capsule->'before'=coalesce(before_state,'null'::jsonb)
                    AND r.capsule->'after'=after_state
        ) THEN RAISE EXCEPTION 'authority_observation_relay_required'; END IF;
        RETURN NULL;
    END $$;
    CREATE CONSTRAINT TRIGGER require_authority_observation_relay
        AFTER INSERT OR UPDATE ON control.membership_observations
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION control.guard_authority_observation();

    CREATE FUNCTION control.guard_policy_activation() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE before_id uuid; before_revision bigint:=0; previous_sequence bigint:=0;
        source_agent uuid; after_state jsonb;
    BEGIN
        IF TG_OP='UPDATE' THEN
            IF NEW.slot<>OLD.slot OR (OLD.recovery_gap AND ROW(NEW.recovery_gap,
                NEW.recovery_gap_change_id,NEW.recovery_gap_body_sha256) IS DISTINCT FROM
                    ROW(OLD.recovery_gap,OLD.recovery_gap_change_id,OLD.recovery_gap_body_sha256))
            THEN RAISE EXCEPTION 'immutable_policy_authority_gap'; END IF;
            before_id:=OLD.activation_id;
            before_revision:=OLD.revision;
            previous_sequence:=OLD.recovery_sequence;
        END IF;
        IF NEW.slot NOT IN ('policy','limits') THEN RETURN NULL; END IF;
        SELECT i.instance_id INTO source_agent FROM control.instance i WHERE singleton;
        SELECT jsonb_build_object('activationId',activation_id,'revision',record->'revision',
            'definitionSha256',record->'definitionRef'->'sha256','state',record->'state')
            INTO after_state FROM control.definition_activations
            WHERE activation_id=NEW.activation_id AND record->>'kind'=NEW.slot;
        IF NEW.recovery_gap THEN
            IF NEW.activation_id IS DISTINCT FROM before_id
                OR NEW.revision<>before_revision+1 OR NEW.recovery_sequence<>previous_sequence
                OR after_state->>'state' IS DISTINCT FROM 'revoked'
            THEN RAISE EXCEPTION 'invalid_policy_authority_gap'; END IF;
            RETURN NULL;
        END IF;
        IF NEW.recovery_sequence=0 AND NOT EXISTS(
            SELECT 1 FROM control.recovery_authority_enrollment
        ) THEN RETURN NULL; END IF;
        IF NEW.revision<>before_revision+1 OR NEW.recovery_sequence<>previous_sequence+1
            OR NOT EXISTS(
                SELECT 1 FROM control.recovery_authority_outbox r
                    WHERE r.topic=NEW.slot AND r.subject=source_agent
                        AND r.sequence=NEW.recovery_sequence
                        AND r.mutation_xid=pg_current_xact_id()::text
                        AND r.capsule->>'kind'='policy_activation_changed'
                        AND r.capsule->>'slot'=NEW.slot
                        AND (r.capsule->'before'->>'activationId') IS NOT DISTINCT FROM
                            before_id::text
                        AND r.capsule->'after'=after_state
        ) THEN RAISE EXCEPTION 'policy_authority_relay_required'; END IF;
        RETURN NULL;
    END $$;
    CREATE CONSTRAINT TRIGGER require_policy_authority_relay
        AFTER INSERT OR UPDATE ON control.activation_slots
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION control.guard_policy_activation();

    CREATE FUNCTION control.require_authority_relay_owner() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF (NEW.topic='membership_observations' AND NOT EXISTS(
            SELECT 1 FROM control.membership_observations WHERE agent_id=NEW.subject
                AND recovery_sequence=NEW.sequence
        )) OR (NEW.topic IN ('policy','limits') AND NOT EXISTS(
            SELECT 1 FROM control.activation_slots
                WHERE slot=NEW.topic AND recovery_sequence=NEW.sequence
        )) THEN RAISE EXCEPTION 'authority_relay_mutation_required'; END IF;
        RETURN NULL;
    END $$;
    CREATE CONSTRAINT TRIGGER require_authority_relay_owner
        AFTER INSERT ON control.recovery_authority_outbox
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION control.require_authority_relay_owner();
    REVOKE ALL ON FUNCTION control.pin_authority_relay(),control.guard_authority_observation(),
        control.guard_policy_activation(),control.require_authority_relay_owner() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Preserve authority floors and pending signed publication."""
    raise RuntimeError("service_schema_downgrade_not_supported")
