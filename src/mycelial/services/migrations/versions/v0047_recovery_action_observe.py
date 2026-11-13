"""Keep actual broker receipt observations with their independent publication barrier."""

from alembic import op

revision = "0047_recovery_action_observe"
down_revision = "0046_recovery_approved_action"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Grant no response-byte storage or new business authority to the observation relay."""
    op.execute("""
    CREATE TABLE control.recovery_action_observations (
        action_id uuid PRIMARY KEY REFERENCES control.recovery_action_claims(action_id),
        capsule jsonb NOT NULL CHECK(jsonb_typeof(capsule)='object'
            AND octet_length(capsule::text)<=8192),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE FUNCTION control.pin_action_observation() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE actual control.broker_actions%ROWTYPE;
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_recovery_action_observation'; END IF;
        IF TG_OP='UPDATE' AND (ROW(NEW.action_id,NEW.capsule,NEW.intent_receipt)
                IS DISTINCT FROM ROW(OLD.action_id,OLD.capsule,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_recovery_action_observation';
        END IF;
        SELECT * INTO actual FROM control.broker_actions WHERE action_id=NEW.action_id;
        IF actual.receipt IS NULL
            OR NEW.capsule->>'kind' IS DISTINCT FROM 'action_observed'
            OR NEW.capsule->>'actionId' IS DISTINCT FROM NEW.action_id::text
            OR NEW.capsule->>'claimId' IS DISTINCT FROM actual.claim_id::text
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM repeat('0',64)
            OR NEW.capsule->>'receiptId' IS DISTINCT FROM actual.receipt->>'receiptId'
            OR NEW.capsule->>'observedAt' IS DISTINCT FROM actual.receipt->>'observedAt'
            OR NEW.capsule->>'outcome' IS DISTINCT FROM actual.receipt->>'outcome'
            OR NEW.capsule->>'effectState' IS DISTINCT FROM actual.receipt->>'effectState'
            OR NEW.capsule->>'responseStatus' IS DISTINCT FROM actual.response_status::text
            OR NEW.capsule->>'resultSha256' IS DISTINCT FROM actual.result_sha256
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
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
            RAISE EXCEPTION 'invalid_recovery_action_observation';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_recovery_action_observation BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_action_observations
        FOR EACH ROW EXECUTE FUNCTION control.pin_action_observation();
    REVOKE ALL ON control.recovery_action_observations FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_action_observation() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase evidence of an already observed action or reopen its spent claim."""
    raise RuntimeError("service_schema_downgrade_not_supported")
