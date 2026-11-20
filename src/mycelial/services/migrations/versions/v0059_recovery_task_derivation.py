"""Retain immutable task-derivation relays with their observed, uncaptured task parent."""

from alembic import op

revision = "0059_recovery_task_derivation"
down_revision = "0058_recovery_checkpoint_removal"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep bounded task/parent/clock plans and acknowledge only exact terminal evidence."""
    op.execute("""
    CREATE TABLE control.recovery_task_derivation_outbox (
        content_id uuid PRIMARY KEY REFERENCES control.origin_contents(artifact_id),
        transaction_id uuid NOT NULL UNIQUE,
        request_binding_sha256 varchar(64) NOT NULL
            CHECK(request_binding_sha256 ~ '^[0-9a-f]{64}$'),
        collection_plan jsonb NOT NULL CHECK(jsonb_typeof(collection_plan)='object'
            AND octet_length(collection_plan::text)<=65536),
        intent_receipt jsonb NOT NULL CHECK(jsonb_typeof(intent_receipt)='object'
            AND octet_length(intent_receipt::text)<=3072),
        terminal_receipt jsonb CHECK(jsonb_typeof(terminal_receipt)='object'
            AND octet_length(terminal_receipt::text)<=3072)
    );
    CREATE FUNCTION control.pin_task_derivation_outbox() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_task_derivation'; END IF;
        IF TG_OP='UPDATE' AND (
            ROW(NEW.content_id,NEW.transaction_id,NEW.request_binding_sha256,
                NEW.collection_plan,NEW.intent_receipt)
            IS DISTINCT FROM ROW(OLD.content_id,OLD.transaction_id,OLD.request_binding_sha256,
                OLD.collection_plan,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_task_derivation';
        END IF;
        IF NEW.collection_plan->>'contentId' IS DISTINCT FROM NEW.content_id::text
            OR jsonb_typeof(NEW.collection_plan->'sourceIds') IS DISTINCT FROM 'array'
            OR jsonb_array_length(NEW.collection_plan->'sourceIds') > 63
            OR jsonb_typeof(NEW.collection_plan->'sourceBindings') IS DISTINCT FROM 'array'
            OR jsonb_array_length(NEW.collection_plan->'sourceBindings')
                IS DISTINCT FROM jsonb_array_length(NEW.collection_plan->'sourceIds')
            OR jsonb_typeof(NEW.collection_plan->'taskParent') IS DISTINCT FROM 'object'
            OR NEW.collection_plan->'taskParent'->'parentCaptured' IS DISTINCT FROM 'false'
            OR NEW.intent_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM NEW.transaction_id::text
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256'
                OR NEW.terminal_receipt->'authorityRef' IS DISTINCT FROM
                    NEW.intent_receipt->'authorityRef'
                OR NEW.terminal_receipt->>'streamId'
                    IS DISTINCT FROM NEW.intent_receipt->>'streamId'
                OR NEW.terminal_receipt->>'epoch'
                    IS DISTINCT FROM NEW.intent_receipt->>'epoch')) THEN
            RAISE EXCEPTION 'invalid_task_derivation';
        END IF;
        RETURN NEW;
    END $$;
    CREATE TRIGGER immutable_task_derivation BEFORE INSERT OR UPDATE OR DELETE
        ON control.recovery_task_derivation_outbox FOR EACH ROW
        EXECUTE FUNCTION control.pin_task_derivation_outbox();
    REVOKE ALL ON control.recovery_task_derivation_outbox FROM PUBLIC;
    REVOKE ALL ON FUNCTION control.pin_task_derivation_outbox() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard first collection clocks, task bindings or publication uncertainty."""
    raise RuntimeError("service_schema_downgrade_not_supported")
