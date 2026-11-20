"""Join the explicit captured task-parent subtype at the actual SQL owner."""

from alembic import op

revision = "0071_recovery_task_input_parent"
down_revision = "0070_recovery_payload_bound"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Join captured parents to exact first-input publication; preserve historical parents."""
    op.execute("""
    CREATE OR REPLACE FUNCTION control.pin_task_derivation_outbox() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    DECLARE parent jsonb; captured record;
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
            OR (NEW.collection_plan->'taskParent'->'parentCaptured' IS DISTINCT FROM 'false'
                AND NEW.collection_plan->'taskParent'->'parentCaptured' IS DISTINCT FROM 'true')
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
        parent:=NEW.collection_plan->'taskParent';
        IF parent->'parentCaptured'='true'::jsonb THEN
            SELECT * INTO captured FROM control.recovery_retention_records
                WHERE record_kind='task_input'
                    AND record_id::text=parent->'firstBoundRef'->>'recordId'
                    AND record_key_sha256=encode(sha256(convert_to(
                        to_jsonb((parent->>'taskId')||'/input')::text,'UTF8')),'hex');
            IF NOT FOUND THEN RAISE EXCEPTION 'invalid_task_derivation'; END IF;
            IF captured.intent_receipt IS NULL OR captured.completion IS NULL
                OR captured.terminal_receipt IS NULL
                OR parent->'firstBoundRef' IS DISTINCT FROM captured.bound_plan->'recordRef'
                OR parent->>'firstIntentHash' IS DISTINCT FROM
                    captured.intent_receipt->>'recordHash'
                OR parent->>'firstCommitHash' IS DISTINCT FROM
                    captured.terminal_receipt->>'recordHash'
                OR parent->>'inputCollectedAt' IS DISTINCT FROM captured.bound_plan->>'collectedAt'
                OR parent->>'inputDeleteBy' IS DISTINCT FROM
                    captured.completion->>'effectiveDeleteBy'
                OR parent->>'provenanceSha256' IS DISTINCT FROM
                    captured.completion->>'metadataSha256' THEN
                RAISE EXCEPTION 'invalid_task_derivation';
            END IF;
        END IF;
        RETURN NEW;
    END $$;
    """)


def downgrade() -> None:
    """Retain actual captured task-parent references without changing historical wire records."""
    raise RuntimeError("service_schema_downgrade_not_supported")
