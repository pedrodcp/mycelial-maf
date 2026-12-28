"""Let the reclaim role delete superseded and closed delivery relays."""

from alembic import op
from sqlalchemy import text

revision = "0083_delivery_reclaim"
down_revision = "0082_relay_reclaim"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Enable the ``delivery_change`` kind and keep every other kind refused.

    An inbox receipt closes at ``processed`` and an outbox intent at
    ``recorded``. No path leaves either state. Every delivery relay charges
    storage, so its owner holds the storage lock that ``reclaim_relays`` holds
    here: no relay can join a subject between these checks and the delete.
    """
    op.execute("""
    CREATE OR REPLACE FUNCTION control.pin_delivery_change() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF TG_OP='DELETE' THEN
            IF control.is_relay_reclaim() AND OLD.terminal_receipt IS NOT NULL THEN
                RETURN OLD;
            END IF;
            RAISE EXCEPTION 'immutable_delivery_relay';
        END IF;
        IF TG_OP='INSERT' AND EXISTS(SELECT FROM control.recovery_relay_tombstones
            WHERE relay_kind='delivery_change' AND subject=NEW.subject)
        THEN RAISE EXCEPTION 'closed_delivery_subject'; END IF;
        IF TG_OP='INSERT' AND (
            NEW.mutation_xid<>pg_current_xact_id()::text OR NEW.terminal_receipt IS NOT NULL
            OR NOT EXISTS(SELECT 1 FROM control.recovery_delivery_enrollment e
                WHERE e.profile_sha256=NEW.profile_sha256 AND e.database_role=current_user)
        ) THEN RAISE EXCEPTION 'delivery_relay_owner_required'; END IF;
        IF TG_OP='UPDATE' AND (
            to_jsonb(NEW)-'terminal_receipt' IS DISTINCT FROM to_jsonb(OLD)-'terminal_receipt'
            OR OLD.terminal_receipt IS NOT NULL OR NEW.terminal_receipt IS NULL
        ) THEN RAISE EXCEPTION 'immutable_delivery_relay'; END IF;
        IF NEW.capsule->>'kind' IS DISTINCT FROM 'delivery_changed'
            OR NEW.capsule->'plan'->>'changeId' IS DISTINCT FROM NEW.change_id::text
            OR NEW.capsule->'plan'->>'subjectId' IS DISTINCT FROM NEW.subject::text
            OR NEW.capsule->'plan'->>'family' IS DISTINCT FROM NEW.family
            OR coalesce(NEW.capsule->'after'->>'receiptId',NEW.capsule->'after'->>'intentId')
                IS DISTINCT FROM NEW.row_id::text
            OR NEW.intent_receipt->>'phase' IS DISTINCT FROM 'intent'
            OR NEW.capsule->>'intentHash' IS DISTINCT FROM NEW.intent_receipt->>'recordHash'
            OR (NEW.terminal_receipt IS NOT NULL AND (
                NEW.terminal_receipt->>'phase' IS DISTINCT FROM 'commit'
                OR NEW.terminal_receipt->>'transactionId' IS DISTINCT FROM
                    NEW.intent_receipt->>'transactionId'
                OR NEW.terminal_receipt->>'bindingSha256' IS DISTINCT FROM
                    NEW.intent_receipt->>'bindingSha256'))
        THEN RAISE EXCEPTION 'invalid_delivery_relay'; END IF;
        RETURN NEW;
    END $$;

    CREATE OR REPLACE FUNCTION control.reclaim_relay_rows(kind control.relay_kind, keys uuid[])
    RETURNS TABLE(relay_key uuid, subject uuid, row_key uuid, relay_ordinal bigint,
        terminal_receipt jsonb, fixed_bytes integer, sealed boolean, facts jsonb)
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    #variable_conflict use_column
    BEGIN
        IF kind<>'delivery_change' THEN RAISE EXCEPTION 'relay_kind_not_reclaimable'; END IF;
        IF EXISTS(
            SELECT FROM control.recovery_delivery_changes c WHERE c.change_id=ANY(keys) AND (
                -- A gap or an unpublished relay still needs this subject's evidence.
                EXISTS(SELECT FROM control.recovery_delivery_gaps g
                    WHERE g.family=c.family AND g.subject=c.subject)
                OR EXISTS(SELECT FROM control.recovery_delivery_changes p
                    WHERE p.family=c.family AND p.subject=c.subject
                        AND p.terminal_receipt IS NULL)
                -- The head goes only with its whole closed subject.
                OR (NOT EXISTS(SELECT FROM control.recovery_delivery_changes n
                        WHERE n.family=c.family AND n.subject=c.subject AND n.ordinal>c.ordinal)
                    AND (EXISTS(SELECT FROM control.recovery_delivery_changes r
                            WHERE r.family=c.family AND r.subject=c.subject
                                AND r.change_id<>ALL(keys))
                        OR NOT (
                            (c.family='inbox' AND EXISTS(SELECT FROM control.inbox i
                                WHERE i.receipt_id=c.row_id AND i.state='processed'))
                            OR (c.family='outbox' AND EXISTS(SELECT FROM control.outbox o
                                WHERE o.intent_id=c.row_id AND o.state='recorded')))))))
        THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
        RETURN QUERY WITH heads AS (
            SELECT DISTINCT ON (h.family,h.subject) h.change_id
            FROM control.recovery_delivery_changes h
            WHERE (h.family,h.subject) IN (SELECT k.family,k.subject
                FROM control.recovery_delivery_changes k WHERE k.change_id=ANY(keys))
            ORDER BY h.family,h.subject,h.ordinal DESC
        ) DELETE FROM control.recovery_delivery_changes d WHERE d.change_id=ANY(keys)
            RETURNING d.change_id,d.subject,d.row_id,d.ordinal,d.terminal_receipt,32768,
                d.change_id IN (SELECT heads.change_id FROM heads),NULL::jsonb;
    END $$;
    """)
    connection = op.get_bind()
    role = connection.dialect.identifier_preparer.quote(
        connection.execute(
            text("SELECT database_role::text FROM control.recovery_relay_reclaim_role")
        ).scalar_one()
    )
    for statement in (
        f"GRANT SELECT,DELETE ON control.recovery_delivery_changes TO {role}",
        f"GRANT SELECT ON control.recovery_delivery_gaps TO {role}",
        f"GRANT SELECT(receipt_id,state) ON control.inbox TO {role}",
        f"GRANT SELECT(intent_id,state) ON control.outbox TO {role}",
    ):
        connection.exec_driver_sql(statement)


def downgrade() -> None:
    """Never re-open a subject that a tombstone closed."""
    raise RuntimeError("service_schema_downgrade_not_supported")
