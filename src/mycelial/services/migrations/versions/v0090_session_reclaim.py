"""Let the reclaim role delete session relays between a root and its head."""

from alembic import op
from sqlalchemy import text

revision = "0090_session_reclaim"
down_revision = "0089_action_reclaim"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Enable the ``session_change`` kind; the other steps are unchanged."""
    op.execute("""
    CREATE FUNCTION control.guard_session_reclaim() RETURNS trigger
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    BEGIN
        IF NOT control.is_relay_reclaim() OR OLD.terminal_receipt IS NULL
        THEN RAISE EXCEPTION 'immutable_session_relay'; END IF;
        RETURN OLD;
    END $$;
    REVOKE ALL ON FUNCTION control.guard_session_reclaim() FROM PUBLIC;
    DROP TRIGGER immutable_session_relay ON control.recovery_session_changes;
    CREATE TRIGGER immutable_session_relay BEFORE INSERT OR UPDATE
        ON control.recovery_session_changes FOR EACH ROW
        EXECUTE FUNCTION control.pin_session_change();
    CREATE TRIGGER guard_session_reclaim BEFORE DELETE
        ON control.recovery_session_changes FOR EACH ROW
        EXECUTE FUNCTION control.guard_session_reclaim();

    CREATE OR REPLACE FUNCTION control.reclaim_relay_rows(kind control.relay_kind, keys uuid[])
    RETURNS TABLE(relay_key uuid, subject uuid, row_key uuid, relay_ordinal bigint,
        terminal_receipt jsonb, fixed_bytes integer, sealed boolean, facts jsonb)
    LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
    #variable_conflict use_column
    BEGIN
        IF kind='accounting_change' THEN
            IF EXISTS(
                SELECT FROM control.recovery_accounting_changes c
                WHERE c.change_id=ANY(keys) AND (
                    -- The latest published relay proves the current state.
                    NOT EXISTS(SELECT FROM control.recovery_accounting_changes n
                        WHERE n.family=c.family AND n.subject=c.subject
                            AND n.ordinal>c.ordinal AND n.terminal_receipt IS NOT NULL)
                    OR EXISTS(SELECT FROM control.recovery_accounting_changes p
                        WHERE p.family=c.family AND p.subject=c.subject
                            AND p.ordinal<c.ordinal AND p.terminal_receipt IS NULL)
                    -- A goal goes from its first relay up: a guard pairs each step
                    -- release, and each end of pursuit, with an earlier relay.
                    OR (c.family='goals' AND EXISTS(
                        SELECT FROM control.recovery_accounting_changes e
                        WHERE e.family=c.family AND e.subject=c.subject
                            AND e.ordinal<c.ordinal AND e.change_id<>ALL(keys)))
                    OR EXISTS(SELECT FROM control.recovery_accounting_gaps g
                        WHERE g.family=c.family AND g.subject=c.subject)
                    -- Pins: these readers still ask for this exact relay.
                    OR EXISTS(SELECT FROM control.recovery_action_changes a
                        WHERE a.capsule->>'quotaChangeId'=c.change_id::text)
                    OR EXISTS(SELECT FROM control.retention_health h
                        WHERE h.quota_frozen_id=c.change_id
                            OR h.quota_frozen_id::text=
                                c.capsule#>>'{plan,ownerOperationId}')))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_accounting_changes d
                WHERE d.change_id=ANY(keys)
                RETURNING d.change_id,d.subject,d.subject,d.ordinal,d.terminal_receipt,32768,
                    false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='child_change' THEN
            IF EXISTS(
                SELECT FROM control.recovery_child_changes c
                WHERE c.change_id=ANY(keys) AND (
                    -- The latest published relay proves the current state.
                    NOT EXISTS(SELECT FROM control.recovery_child_changes n
                        WHERE n.family=c.family AND n.subject=c.subject
                            AND n.ordinal>c.ordinal AND n.terminal_receipt IS NOT NULL)
                    OR EXISTS(SELECT FROM control.recovery_child_changes p
                        WHERE p.family=c.family AND p.subject=c.subject
                            AND p.ordinal<c.ordinal AND p.terminal_receipt IS NULL)
                    OR EXISTS(SELECT FROM control.recovery_child_gaps g
                        WHERE g.family=c.family AND g.subject=c.subject)
                    -- The latest delegation holds the provider revision, and may
                    -- be older than the head of the same attempt.
                    OR (c.capsule#>>'{after,kind}'='delegation' AND NOT EXISTS(
                        SELECT FROM control.recovery_child_changes d
                        WHERE d.family=c.family AND d.subject=c.subject
                            AND d.ordinal>c.ordinal AND d.terminal_receipt IS NOT NULL
                            AND d.capsule#>>'{after,kind}'='delegation'))))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_child_changes d
                WHERE d.change_id=ANY(keys)
                RETURNING d.change_id,d.subject,d.subject,d.ordinal,d.terminal_receipt,32768,
                    false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='action_change' THEN
            IF (SELECT gap_overflow FROM control.recovery_action_change_health)
                OR EXISTS(
                SELECT FROM control.recovery_action_changes c
                WHERE c.change_id=ANY(keys) AND (
                    -- Each broker relay stays: its action names it by a fixed key.
                    c.family='broker_actions'
                    -- The latest published relay proves the current state.
                    OR NOT EXISTS(SELECT FROM control.recovery_action_changes n
                        WHERE n.family=c.family AND n.subject=c.subject
                            AND n.ordinal>c.ordinal AND n.terminal_receipt IS NOT NULL)
                    OR EXISTS(SELECT FROM control.recovery_action_changes p
                        WHERE p.family=c.family AND p.subject=c.subject
                            AND p.ordinal<c.ordinal AND p.terminal_receipt IS NULL)
                    OR EXISTS(SELECT FROM control.recovery_action_change_gaps g
                        WHERE g.family=c.family AND g.subject=c.subject)
                    -- Pins: the owning row still asks for this exact relay.
                    OR (c.family='approvals' AND EXISTS(SELECT FROM control.approvals o
                        WHERE o.approval_id=c.subject AND o.recovery_change_id=c.change_id))
                    OR (c.family='configuration_claims' AND EXISTS(
                        SELECT FROM control.configuration_claims o
                        WHERE o.claim_id=c.subject AND o.recovery_action_change_id=c.change_id))
                    OR (c.family='disclosure_decisions' AND EXISTS(
                        SELECT FROM control.disclosure_decisions o
                        WHERE o.disclosure_id=c.subject
                            AND o.recovery_action_change_id=c.change_id))
                    OR (c.family='disclosure_sends' AND EXISTS(
                        SELECT FROM control.disclosure_sends o
                        WHERE o.action_id=c.subject AND o.recovery_action_change_id=c.change_id))
                    OR (c.family='work_attempts' AND EXISTS(SELECT FROM control.work_attempts o
                        WHERE o.action_id=c.subject
                            AND o.recovery_action_change_id=c.change_id))))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_action_changes d
                WHERE d.change_id=ANY(keys)
                RETURNING d.change_id,d.subject,d.subject,d.ordinal,d.terminal_receipt,16384,
                    false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='session_change' THEN
            IF EXISTS(
                SELECT FROM control.recovery_session_changes c
                WHERE c.change_id=ANY(keys) AND (
                    -- The first relay is the root that each later plan names.
                    NOT EXISTS(SELECT FROM control.recovery_session_changes r
                        WHERE r.family=c.family AND r.subject=c.subject
                            AND r.ordinal<c.ordinal AND r.change_id<>ALL(keys))
                    -- The latest published relay proves the current state.
                    OR NOT EXISTS(SELECT FROM control.recovery_session_changes n
                        WHERE n.family=c.family AND n.subject=c.subject
                            AND n.ordinal>c.ordinal AND n.terminal_receipt IS NOT NULL)
                    OR EXISTS(SELECT FROM control.recovery_session_changes p
                        WHERE p.family=c.family AND p.subject=c.subject
                            AND p.ordinal<c.ordinal AND p.terminal_receipt IS NULL)
                    OR EXISTS(SELECT FROM control.recovery_session_gaps g
                        WHERE g.family=c.family AND g.subject=c.subject)))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_session_changes d
                WHERE d.change_id=ANY(keys)
                RETURNING d.change_id,d.subject,d.subject,d.ordinal,d.terminal_receipt,32768,
                    false,NULL::jsonb;
            RETURN;
        END IF;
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
        f"GRANT SELECT,DELETE ON control.recovery_session_changes TO {role}",
        f"GRANT SELECT ON control.recovery_session_gaps TO {role}",
    ):
        connection.exec_driver_sql(statement)


def downgrade() -> None:
    """Never claim that a deleted relay can come back."""
    raise RuntimeError("service_schema_downgrade_not_supported")
