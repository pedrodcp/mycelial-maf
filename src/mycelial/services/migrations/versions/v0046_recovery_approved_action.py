"""Pin exact atomic approval consumption together with its irreversible action claim."""

from alembic import op

revision = "0046_recovery_approved_action"
down_revision = "0045_recovery_action_claim"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Allow closed approved capsules only after the owning consumption committed in SQL."""
    op.execute("""
    CREATE OR REPLACE FUNCTION control.pin_action_claim() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN RAISE EXCEPTION 'immutable_recovery_action_claim'; END IF;
        IF TG_OP='UPDATE' AND (ROW(NEW.action_id,NEW.capsule,NEW.intent_receipt)
                IS DISTINCT FROM ROW(OLD.action_id,OLD.capsule,OLD.intent_receipt)
            OR (OLD.terminal_receipt IS NOT NULL
                AND NEW.terminal_receipt IS DISTINCT FROM OLD.terminal_receipt)) THEN
            RAISE EXCEPTION 'immutable_recovery_action_claim';
        END IF;
        IF coalesce(NEW.capsule->>'kind','') NOT IN ('action_claimed','approved_action_claimed')
            OR NEW.capsule->>'actionId' IS DISTINCT FROM NEW.action_id::text
            OR NEW.capsule->>'claimId' IS DISTINCT FROM NEW.action_id::text
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM repeat('0',64)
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
            RAISE EXCEPTION 'invalid_recovery_action_claim';
        END IF;
        IF NEW.capsule->>'kind'='approved_action_claimed' AND (
            jsonb_typeof(NEW.capsule->'approval') IS DISTINCT FROM 'object'
            OR NOT EXISTS (
                SELECT 1 FROM control.approvals p WHERE
                p.approval_id=(NEW.capsule->'approval'->>'approvalId')::uuid
                AND p.action_id=NEW.action_id AND p.consumed_claim_id=NEW.action_id
                AND p.record->>'state'='consumed'
                AND p.record->>'revision'=NEW.capsule->'approval'->>'afterRevision'
                AND p.record->>'consumedAt'=NEW.capsule->'approval'->>'consumedAt'
                AND p.binding_sha256=NEW.capsule->'approval'->>'bindingSha256'
            )
        ) THEN
            RAISE EXCEPTION 'invalid_recovery_approval_consumption';
        END IF;
        RETURN NEW;
    END $$;
    REVOKE ALL ON FUNCTION control.pin_action_claim() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never erase consumption evidence or reopen an independently spent owner grant."""
    raise RuntimeError("service_schema_downgrade_not_supported")
