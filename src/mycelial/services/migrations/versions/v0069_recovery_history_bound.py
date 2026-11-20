"""Require actual history bodies to commit with their independently prior first bound."""

from alembic import op

revision = "0069_recovery_history_bound"
down_revision = "0068_recovery_record_bound"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Join only fixed source tables and server-selected retention catalogue kinds."""
    op.execute("""
    CREATE OR REPLACE FUNCTION control.require_membership_relay() RETURNS trigger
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
        -- A permanent gap permits only monotonic local denial, never approved authority.
        -- The runtime still authenticates the administrator and exact CAS before SQL.
        IF NEW.state IN ('suspended','removed') AND EXISTS(
            SELECT 1 FROM control.retention_health WHERE singleton AND capture_gap)
        THEN RETURN NEW; END IF;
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
    CREATE TRIGGER admit_disclosure_decision AFTER INSERT ON payload.disclosure_decisions
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('disclosure_decision','disclosure_id');
    CREATE TRIGGER admit_disclosure_offer AFTER INSERT ON payload.disclosure_offers
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('disclosure_offer','receipt_id');
    CREATE TRIGGER admit_disclosure_send AFTER INSERT ON payload.disclosure_sends
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('disclosure_send','action_id');
    CREATE TRIGGER admit_work_attempt AFTER INSERT ON payload.work_attempts
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('work_attempt','action_id');
    CREATE TRIGGER admit_membership_reason AFTER INSERT ON payload.membership_reasons
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('membership_reason','agent_id','revision');
    CREATE TRIGGER admit_membership_event AFTER INSERT ON payload.membership_change_events
        FOR EACH ROW EXECUTE FUNCTION
            control.admit_private_retention_record('membership_event','event_id');
    CREATE FUNCTION control.admit_delivery_first_bound() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,control AS $$
    DECLARE captured record;
    BEGIN
        SELECT * INTO captured FROM control.recovery_retention_records
            WHERE record_kind IN ('inbox','outbox') AND record_id=NEW.id
                AND admission_xid IS NULL;
        IF NOT FOUND THEN
            IF EXISTS(SELECT 1 FROM control.recovery_retention_enrollment
                WHERE record_kind IN ('inbox','outbox')) THEN
                RAISE EXCEPTION 'first_retention_intent_required';
            END IF;
            RETURN NEW;
        END IF;
        IF captured.intent_receipt IS NULL THEN
            RAISE EXCEPTION 'first_retention_intent_required';
        END IF;
        UPDATE control.recovery_retention_records SET admission_xid=pg_current_xact_id()::text
            WHERE record_kind=captured.record_kind AND record_id=captured.record_id;
        RETURN NEW;
    END $$;
    CREATE TRIGGER admit_delivery_first_bound AFTER INSERT ON payload.deliveries
        FOR EACH ROW EXECUTE FUNCTION control.admit_delivery_first_bound();
    REVOKE ALL ON FUNCTION control.admit_delivery_first_bound() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Keep actual history completion and immutable first clocks."""
    raise RuntimeError("service_schema_downgrade_not_supported")
