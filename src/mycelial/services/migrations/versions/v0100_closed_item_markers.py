"""Let the reclaim role replace the last action or child relay of a closed item."""

from alembic import op
from sqlalchemy import text

revision = "0100_closed_item_markers"
down_revision = "0099_acceptance_reclaim"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Seal the head of a closed action or child item; no new kind is enabled."""
    op.execute("""
    -- Families of one kind can share a subject, and a marker is unique by kind and
    -- subject. So the marker of these kinds names the family and the subject.
    CREATE FUNCTION control.relay_marker_subject(family text, subject uuid) RETURNS uuid
    LANGUAGE sql IMMUTABLE STRICT SET search_path=pg_catalog,control AS $$
        SELECT substr(encode(sha256(convert_to($1||'/'||$2::text,'UTF8')),'hex'),1,32)::uuid
    $$;
    -- A guard finds the marker of an action by the key that the owning row names.
    CREATE INDEX relay_tombstone_head ON control.recovery_relay_tombstones(head_change_key);

    CREATE FUNCTION control.action_item_closed(family text, subject uuid) RETURNS boolean
    LANGUAGE sql STABLE STRICT SET search_path=pg_catalog,control AS $$
        -- A denial or a revocation is not listed: its relay always stays.
        SELECT CASE $1
            WHEN 'approvals' THEN EXISTS(SELECT FROM control.approvals o
                WHERE o.approval_id=$2 AND o.record->>'state'='consumed')
            WHEN 'configuration_claims' THEN EXISTS(SELECT FROM control.configuration_claims o
                WHERE o.claim_id=$2)
            WHEN 'disclosure_decisions' THEN EXISTS(SELECT FROM control.disclosure_decisions o
                WHERE o.disclosure_id=$2 AND o.state='approved' AND o.claim_id IS NOT NULL)
            WHEN 'disclosure_sends' THEN EXISTS(SELECT FROM control.disclosure_sends o
                WHERE o.action_id=$2 AND o.state='settled')
            WHEN 'work_attempts' THEN EXISTS(SELECT FROM control.work_attempts o
                WHERE o.action_id=$2 AND o.record->>'state' IN ('accepted','declined'))
            ELSE false END
    $$;
    CREATE FUNCTION control.child_item_closed(family text, subject uuid, after jsonb)
    RETURNS boolean
    LANGUAGE sql STABLE STRICT SET search_path=pg_catalog,control AS $$
        SELECT coalesce(CASE
            -- A provider decision has a derived subject and no owning row of its own.
            WHEN $3->>'kind'='provider_decision' THEN $3->>'decision'<>'pending'
            WHEN $1='work_tasks' THEN EXISTS(SELECT FROM control.work_tasks t
                WHERE t.task_id=$2 AND t.record->>'lifecycle'<>'open'
                    AND t.record#>>'{cancellation,state}' IN ('none','confirmed')
                    AND t.record#>>'{cancellation,childrenStopState}' IN ('none','confirmed'))
            WHEN $1='goal_work' THEN $3->>'withdrawalState'<>'requested'
                AND $3->>'cancellationState' IN ('none','confirmed')
                AND ($3->>'requestState' IN ('declined','withdrawn','expired')
                    OR ($3->>'requestState'='accepted' AND $3->>'taskLifecycle'<>'open'
                        AND $3->>'childrenStopState' IN ('none','confirmed')))
            WHEN $1='work_attempts' THEN EXISTS(SELECT FROM control.work_attempts a
                JOIN control.work_searches s USING(goal_id,operation_id)
                WHERE a.action_id=$2 AND (
                    -- A child is closed when it stopped and its parent task settled.
                    (s.record#>>'{parentTaskRef,taskId}' IS NOT NULL
                        AND a.record->>'childState' IN ('finished','never_accepted')
                        AND a.record->>'rootReconciled' IS DISTINCT FROM 'false'
                        AND EXISTS(SELECT FROM control.work_tasks t
                            WHERE t.task_id::text=s.record#>>'{parentTaskRef,taskId}'
                                AND t.record->>'lifecycle'<>'open'
                                AND t.record#>>'{cancellation,state}' IN ('none','confirmed')))
                    OR (s.record#>>'{parentTaskRef,taskId}' IS NULL
                        AND (a.record->>'state'='declined'
                            OR (a.record->>'state'='accepted' AND EXISTS(
                                SELECT FROM control.goal_work g WHERE g.action_id=$2
                                    AND g.record->>'taskLifecycle'<>'open'))))))
            END,false)
    $$;
    REVOKE ALL ON FUNCTION control.relay_marker_subject(text,uuid),
        control.action_item_closed(text,uuid),
        control.child_item_closed(text,uuid,jsonb) FROM PUBLIC;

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
                WHERE c.change_id=ANY(keys) AND NOT (
                    -- The last relay of a closed item gets a marker. Only the latest
                    -- delegation, whose facts the marker keeps, may still be there.
                    control.child_item_closed(c.family,c.subject,c.capsule->'after')
                    AND NOT EXISTS(SELECT FROM control.recovery_child_changes o
                        WHERE o.family=c.family AND o.subject=c.subject
                            AND o.change_id<>c.change_id
                            AND (o.ordinal>c.ordinal OR o.terminal_receipt IS NULL
                                OR o.capsule#>>'{after,kind}'<>'delegation'))
                    AND NOT EXISTS(SELECT FROM control.recovery_child_gaps g
                        WHERE g.family=c.family AND g.subject=c.subject)
                    AND NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='child_change'
                            AND s.subject=control.relay_marker_subject(c.family,c.subject))
                ) AND NOT (
                    -- The marker already keeps the facts of an older relay.
                    EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='child_change' AND s.head_ordinal>c.ordinal
                            AND s.subject=control.relay_marker_subject(c.family,c.subject))
                ) AND (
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
                RETURNING d.change_id,control.relay_marker_subject(d.family,d.subject),
                    d.subject,d.ordinal,d.terminal_receipt,32768,
                    -- This statement still sees each row that it deletes. A relay
                    -- that is older than the marker needs no marker of its own.
                    NOT EXISTS(SELECT FROM control.recovery_child_changes n
                        WHERE n.family=d.family AND n.subject=d.subject
                            AND n.ordinal>d.ordinal)
                    AND NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='child_change' AND s.head_ordinal>d.ordinal
                            AND s.subject=control.relay_marker_subject(d.family,d.subject)),
                    (SELECT jsonb_build_object('operation',o.capsule#>'{plan,operation}',
                            'parentTaskId',o.capsule#>'{after,parentTaskId}',
                            'childState',o.capsule#>'{after,childState}',
                            'providerRevision',o.capsule#>'{after,providerRevision}',
                            'providerSha256',o.capsule#>'{after,providerSha256}')
                        FROM control.recovery_child_changes o
                        WHERE o.family=d.family AND o.subject=d.subject
                            AND o.capsule#>>'{after,kind}'='delegation'
                        ORDER BY o.ordinal DESC LIMIT 1);
            RETURN;
        END IF;
        IF kind='action_change' THEN
            IF (SELECT gap_overflow FROM control.recovery_action_change_health)
                OR EXISTS(
                SELECT FROM control.recovery_action_changes c
                WHERE c.change_id=ANY(keys) AND NOT (
                    -- The only relay left of a closed item gets a marker.
                    control.action_item_closed(c.family,c.subject)
                    AND NOT EXISTS(SELECT FROM control.recovery_action_changes o
                        WHERE o.family=c.family AND o.subject=c.subject
                            AND o.change_id<>c.change_id)
                    AND NOT EXISTS(SELECT FROM control.recovery_action_change_gaps g
                        WHERE g.family=c.family AND g.subject=c.subject)
                    AND NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='action_change'
                            AND s.subject=control.relay_marker_subject(c.family,c.subject))
                ) AND (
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
                RETURNING d.change_id,control.relay_marker_subject(d.family,d.subject),
                    d.subject,d.ordinal,d.terminal_receipt,16384,
                    -- This statement still sees each row that it deletes.
                    NOT EXISTS(SELECT FROM control.recovery_action_changes n
                        WHERE n.family=d.family AND n.subject=d.subject
                            AND n.ordinal>d.ordinal),
                    jsonb_build_object('family',d.family,
                        'afterSha256',d.capsule->'afterSha256');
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
        IF kind='worker_session' THEN
            IF EXISTS(
                SELECT FROM control.recovery_worker_sessions c
                WHERE c.transaction_id=ANY(keys) AND (
                    -- The latest published generation proves the current channel,
                    -- until the marker of the finished job does.
                    (NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='worker_stop' AND s.subject=c.job_id)
                    AND NOT EXISTS(SELECT FROM control.recovery_worker_sessions n
                        WHERE n.job_id=c.job_id AND n.before_generation>c.before_generation
                            AND n.terminal_receipt IS NOT NULL))
                    -- Only the oldest generations go: what is left stays a chain.
                    OR EXISTS(SELECT FROM control.recovery_worker_sessions p
                        WHERE p.job_id=c.job_id AND p.before_generation<c.before_generation
                            AND (p.terminal_receipt IS NULL OR p.transaction_id<>ALL(keys)))
                    -- A checkpoint reads the relay that made its generation.
                    OR (NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='worker_stop' AND s.subject=c.job_id)
                    AND EXISTS(SELECT FROM control.recovery_worker_checkpoints k
                        WHERE k.job_id=c.job_id
                            AND (k.capsule->>'generation')::bigint=c.before_generation+1))))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_worker_sessions d
                WHERE d.transaction_id=ANY(keys)
                RETURNING d.transaction_id,d.job_id,d.job_id,d.before_generation,
                    d.terminal_receipt,24576,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='authority' THEN
            IF EXISTS(
                SELECT FROM control.recovery_authority_outbox c
                WHERE c.change_id=ANY(keys) AND (
                    -- A relay that takes authority away stays.
                    c.capsule#>'{after,blocked}'='true'::jsonb
                    OR coalesce(
                        c.capsule#>>'{after,state}' NOT IN ('active','approved'),true)
                    -- The latest published relay proves the current authority.
                    OR NOT EXISTS(SELECT FROM control.recovery_authority_outbox n
                        WHERE n.topic=c.topic AND n.subject=c.subject
                            AND n.sequence>c.sequence AND n.terminal_receipt IS NOT NULL)
                    OR EXISTS(SELECT FROM control.recovery_authority_outbox p
                        WHERE p.topic=c.topic AND p.subject=c.subject
                            AND p.sequence<c.sequence AND p.terminal_receipt IS NULL)
                    -- The owner must have moved on, without a gap or a hold.
                    OR (c.topic='membership_observations' AND NOT EXISTS(
                        SELECT FROM control.membership_observations o
                        WHERE o.agent_id=c.subject AND o.recovery_sequence>c.sequence
                            AND NOT o.recovery_gap AND NOT o.recovery_hold))
                    OR (c.topic<>'membership_observations' AND NOT EXISTS(
                        SELECT FROM control.activation_slots o
                        WHERE o.slot=c.topic AND o.recovery_sequence>c.sequence
                            AND NOT o.recovery_gap))))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_authority_outbox d
                WHERE d.change_id=ANY(keys)
                RETURNING d.change_id,d.subject,d.subject,d.sequence,d.terminal_receipt,16384,
                    false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='fencing' THEN
            IF EXISTS(
                SELECT FROM control.recovery_journal_outbox c
                WHERE c.transaction_id=ANY(keys) AND (
                    -- The latest published generation proves the current lease.
                    NOT EXISTS(SELECT FROM control.recovery_journal_outbox n
                        WHERE n.after_generation>c.after_generation
                            AND n.terminal_receipt IS NOT NULL)
                    OR EXISTS(SELECT FROM control.recovery_journal_outbox p
                        WHERE p.after_generation<c.after_generation
                            AND p.terminal_receipt IS NULL)
                    OR NOT EXISTS(SELECT FROM control.coordinator o
                        WHERE o.generation>c.after_generation)))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_journal_outbox d
                WHERE d.transaction_id=ANY(keys)
                RETURNING d.transaction_id,d.transaction_id,d.transaction_id,d.after_generation,
                    d.terminal_receipt,8192,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='membership' THEN
            IF EXISTS(
                SELECT FROM control.recovery_membership_changes c
                WHERE c.event_id=ANY(keys) AND (
                    -- A relay that suspends or removes a member stays.
                    c.capsule->>'afterState' IS DISTINCT FROM 'approved'
                    -- The latest published relay proves the current membership.
                    OR NOT EXISTS(SELECT FROM control.recovery_membership_changes n
                        WHERE n.agent_id=c.agent_id AND n.after_revision>c.after_revision
                            AND n.terminal_receipt IS NOT NULL)
                    OR EXISTS(SELECT FROM control.recovery_membership_changes p
                        WHERE p.agent_id=c.agent_id AND p.after_revision<c.after_revision
                            AND p.terminal_receipt IS NULL)
                    OR NOT EXISTS(SELECT FROM control.memberships o
                        WHERE o.agent_id=c.agent_id AND o.revision>c.after_revision)))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_membership_changes d
                WHERE d.event_id=ANY(keys)
                RETURNING d.event_id,d.agent_id,d.agent_id,d.after_revision,d.terminal_receipt,
                    16384,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='allocation' THEN
            IF EXISTS(
                SELECT FROM control.recovery_accounting_outbox c
                WHERE c.allocation_id=ANY(keys) AND (
                    -- An ended allocation holds no capacity and accepts no more work.
                    NOT EXISTS(SELECT FROM control.request_allocations a
                        WHERE a.allocation_id=c.allocation_id
                            AND NOT a.reservation_held AND NOT a.continuation_open)
                    OR EXISTS(SELECT FROM control.recovery_allocation_claims p
                        WHERE p.allocation_id=c.allocation_id AND p.terminal_receipt IS NULL)
                    OR EXISTS(SELECT FROM control.recovery_allocation_closures p
                        WHERE p.allocation_id=c.allocation_id AND p.terminal_receipt IS NULL)
                    OR EXISTS(SELECT FROM control.recovery_allocation_observations p
                        WHERE p.allocation_id=c.allocation_id AND p.terminal_receipt IS NULL)
                    OR EXISTS(SELECT FROM control.recovery_allocation_tasks p
                        WHERE p.allocation_id=c.allocation_id AND p.terminal_receipt IS NULL)))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_accounting_outbox d
                WHERE d.allocation_id=ANY(keys)
                RETURNING d.allocation_id,d.allocation_id,d.allocation_id,1::bigint,
                    d.terminal_receipt,16384,true,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='allocation_claim' THEN
            -- The marker of the ended allocation must exist first.
            IF EXISTS(
                SELECT FROM control.recovery_allocation_claims c
                WHERE c.allocation_id=ANY(keys)
                    AND NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='allocation' AND s.subject=c.allocation_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_allocation_claims d
                WHERE d.allocation_id=ANY(keys)
                RETURNING d.allocation_id,d.allocation_id,d.allocation_id,1::bigint,
                    d.terminal_receipt,16384,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='allocation_closure' THEN
            -- The marker of the ended allocation must exist first.
            IF EXISTS(
                SELECT FROM control.recovery_allocation_closures c
                WHERE c.allocation_id=ANY(keys)
                    AND NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='allocation' AND s.subject=c.allocation_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_allocation_closures d
                WHERE d.allocation_id=ANY(keys)
                RETURNING d.allocation_id,d.allocation_id,d.allocation_id,1::bigint,
                    d.terminal_receipt,16384,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='allocation_observation' THEN
            -- The marker of the ended allocation must exist first.
            IF EXISTS(
                SELECT FROM control.recovery_allocation_observations c
                WHERE c.allocation_id=ANY(keys)
                    AND (NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='allocation' AND s.subject=c.allocation_id)
                    -- A task relay names the observation as its parent.
                    OR EXISTS(SELECT FROM control.recovery_allocation_tasks t
                        WHERE t.allocation_id=c.allocation_id)))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_allocation_observations d
                WHERE d.allocation_id=ANY(keys)
                RETURNING d.allocation_id,d.allocation_id,d.allocation_id,1::bigint,
                    d.terminal_receipt,16384,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='allocation_task' THEN
            IF EXISTS(
                SELECT FROM control.recovery_allocation_tasks c
                WHERE c.transaction_id=ANY(keys) AND (
                    NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='allocation' AND s.subject=c.allocation_id)
                    -- The relays of one allocation are a chain: they go together.
                    OR EXISTS(SELECT FROM control.recovery_allocation_tasks t
                        WHERE t.allocation_id=c.allocation_id
                            AND t.transaction_id<>ALL(keys))))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_allocation_tasks d
                WHERE d.transaction_id=ANY(keys)
                RETURNING d.transaction_id,d.allocation_id,d.transaction_id,d.before_revision,
                    d.terminal_receipt,16384,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='action_observation' THEN
            IF EXISTS(
                SELECT FROM control.recovery_action_observations c
                WHERE c.action_id=ANY(keys) AND (
                    -- The live row keeps the receipt that the marker names.
                    NOT EXISTS(SELECT FROM control.broker_actions a
                        WHERE a.action_id=c.action_id AND a.receipt IS NOT NULL)
                    OR NOT EXISTS(SELECT FROM control.recovery_action_claims p
                        WHERE p.action_id=c.action_id AND p.terminal_receipt IS NOT NULL)))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_action_observations d
                USING control.recovery_action_claims p
                WHERE d.action_id=ANY(keys) AND p.action_id=d.action_id
                RETURNING d.action_id,d.action_id,d.action_id,1::bigint,d.terminal_receipt,
                    16384,true,jsonb_build_object(
                        'claimRecordHash',p.terminal_receipt->>'recordHash',
                        'adapterSha256',p.capsule->>'adapterSha256',
                        'parametersSha256',p.capsule->>'parametersSha256',
                        'receiptSha256',d.capsule->>'receiptSha256',
                        'resultSha256',d.capsule->>'resultSha256',
                        'responseStatus',d.capsule->'responseStatus');
            RETURN;
        END IF;
        IF kind='action_claim' THEN
            -- The marker of the observed action must exist first.
            IF EXISTS(
                SELECT FROM control.recovery_action_claims c
                WHERE c.action_id=ANY(keys)
                    AND NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='action_observation' AND s.subject=c.action_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_action_claims d
                WHERE d.action_id=ANY(keys)
                RETURNING d.action_id,d.action_id,d.action_id,1::bigint,
                    d.terminal_receipt,16384,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='consent' THEN
            IF EXISTS(
                SELECT FROM control.recovery_consent_outbox c
                WHERE c.transaction_id=ANY(keys) AND (
                    -- A withdrawal stays.
                    c.capsule->'allowed' IS DISTINCT FROM 'true'::jsonb
                    -- The latest published relay proves the current consent, and
                    -- it also remembers that capture is required.
                    OR NOT EXISTS(SELECT FROM control.recovery_consent_outbox n
                        WHERE n.content_id=c.content_id
                            AND n.before_revision>c.before_revision
                            AND n.terminal_receipt IS NOT NULL)
                    OR EXISTS(SELECT FROM control.recovery_consent_outbox p
                        WHERE p.content_id=c.content_id
                            AND p.before_revision<c.before_revision
                            AND p.terminal_receipt IS NULL)
                    OR NOT EXISTS(SELECT FROM control.origin_contents o
                        WHERE o.artifact_id=c.content_id AND o.revision>c.after_revision)))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_consent_outbox d
                WHERE d.transaction_id=ANY(keys)
                RETURNING d.transaction_id,d.content_id,d.content_id,d.after_revision,
                    d.terminal_receipt,12288,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='collection' THEN
            IF EXISTS(
                SELECT FROM control.recovery_collection_outbox c
                WHERE c.content_id=ANY(keys)
                    AND NOT EXISTS(SELECT FROM control.recovery_deletion_publications p
                        WHERE p.content_id=c.content_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_collection_outbox d
                WHERE d.content_id=ANY(keys)
                RETURNING d.content_id,d.content_id,d.content_id,1::bigint,d.terminal_receipt,
                    16384,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='derived_collection' THEN
            IF EXISTS(
                SELECT FROM control.recovery_derived_collection_outbox c
                WHERE c.content_id=ANY(keys)
                    AND NOT EXISTS(SELECT FROM control.recovery_deletion_publications p
                        WHERE p.content_id=c.content_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_derived_collection_outbox d
                WHERE d.content_id=ANY(keys)
                RETURNING d.content_id,d.content_id,d.content_id,1::bigint,d.terminal_receipt,
                    98304,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='task_derivation' THEN
            IF EXISTS(
                SELECT FROM control.recovery_task_derivation_outbox c
                WHERE c.content_id=ANY(keys)
                    AND NOT EXISTS(SELECT FROM control.recovery_deletion_publications p
                        WHERE p.content_id=c.content_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_task_derivation_outbox d
                WHERE d.content_id=ANY(keys)
                RETURNING d.content_id,d.content_id,d.content_id,1::bigint,d.terminal_receipt,
                    98304,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='file_collection' THEN
            IF EXISTS(
                SELECT FROM control.recovery_file_collection_outbox c
                WHERE c.content_id=ANY(keys)
                    AND NOT EXISTS(SELECT FROM control.recovery_deletion_publications p
                        WHERE p.content_id=c.content_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            -- 12 KiB of the charge stays: it paid for the removal proofs and report.
            RETURN QUERY DELETE FROM control.recovery_file_collection_outbox d
                WHERE d.content_id=ANY(keys)
                RETURNING d.content_id,d.content_id,d.content_id,1::bigint,d.terminal_receipt,
                    20480,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='received_collection' THEN
            IF EXISTS(
                SELECT FROM control.recovery_received_collections c
                WHERE c.content_id=ANY(keys)
                    AND NOT EXISTS(SELECT FROM control.recovery_deletion_publications p
                        WHERE p.content_id=c.content_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            -- 12 KiB of the charge stays: it paid for the removal proofs and report.
            RETURN QUERY DELETE FROM control.recovery_received_collections d
                WHERE d.content_id=ANY(keys)
                RETURNING d.content_id,d.content_id,d.content_id,1::bigint,d.terminal_receipt,
                    53248,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='file_staging' THEN
            IF EXISTS(
                SELECT FROM control.recovery_file_staging c
                WHERE c.staging_id=ANY(keys)
                    AND NOT EXISTS(SELECT FROM control.recovery_deletion_publications p
                        WHERE p.content_id=c.content_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_file_staging d
                WHERE d.staging_id=ANY(keys)
                RETURNING d.staging_id,d.content_id,d.content_id,1::bigint,d.terminal_receipt,
                    24576,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='worker_stop' THEN
            IF EXISTS(
                SELECT FROM control.recovery_worker_stops c
                WHERE c.job_id=ANY(keys) AND (
                    -- The job stopped, and its closed task can't continue or return it.
                    NOT EXISTS(SELECT FROM control.worker_jobs j
                        JOIN control.work_tasks t USING(task_id)
                        WHERE j.job_id=c.job_id AND NOT j.session_active
                            AND j.job->>'state'='stopped' AND j.session->>'state'='revoked'
                            AND t.record->>'lifecycle' IN
                                ('completed','failed','cancelled','expired'))
                    OR EXISTS(SELECT FROM control.work_requests r
                        WHERE r.task_id=c.task_id AND r.reserved)
                    -- Each other relay of the job is published.
                    OR NOT EXISTS(SELECT FROM control.recovery_worker_launches l
                        WHERE l.job_id=c.job_id AND l.terminal_receipt IS NOT NULL)
                    OR EXISTS(SELECT FROM control.recovery_worker_sessions p
                        WHERE p.job_id=c.job_id AND p.terminal_receipt IS NULL)
                    OR EXISTS(SELECT FROM control.recovery_session_changes p
                        WHERE p.family='worker_jobs' AND p.subject=c.job_id
                            AND p.terminal_receipt IS NULL)
                    OR EXISTS(SELECT FROM control.recovery_session_gaps g
                        WHERE g.family='worker_jobs' AND g.subject=c.job_id)
                    -- A saved checkpoint reads the launch until its removal is published.
                    OR EXISTS(SELECT FROM control.recovery_worker_checkpoints k
                        WHERE k.job_id=c.job_id AND NOT EXISTS(
                            SELECT FROM control.recovery_worker_checkpoint_removals m
                            WHERE m.checkpoint_id=k.checkpoint_id))))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_worker_stops d
                WHERE d.job_id=ANY(keys)
                RETURNING d.job_id,d.job_id,d.job_id,1::bigint,d.terminal_receipt,24576,true,
                    jsonb_build_object(
                        'jobSha256',d.capsule->'afterJobSha256',
                        'sessionSha256',d.capsule->'afterSessionSha256',
                        'workerInstanceSha256',encode(sha256(convert_to(
                            d.capsule->>'workerInstanceId','UTF8')),'hex'),
                        'executionState',d.capsule->'executionState',
                        'taskRevision',d.capsule->'afterTaskRevision',
                        'kind',d.capsule->'kind');
            RETURN;
        END IF;
        IF kind='worker_launch' THEN
            IF EXISTS(
                SELECT FROM control.recovery_worker_launches c
                WHERE c.job_id=ANY(keys) AND
                    NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='worker_stop' AND s.subject=c.job_id))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_worker_launches d
                WHERE d.job_id=ANY(keys)
                RETURNING d.job_id,d.job_id,d.job_id,1::bigint,d.terminal_receipt,
                    CASE WHEN jsonb_typeof(d.capsule->'recovery')='object'
                        THEN 98304 ELSE 32768 END,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='worker_checkpoint' THEN
            IF EXISTS(
                SELECT FROM control.recovery_worker_checkpoints c
                WHERE c.checkpoint_id=ANY(keys) AND (
                    NOT EXISTS(SELECT FROM control.recovery_relay_tombstones s
                        WHERE s.relay_kind='worker_stop' AND s.subject=c.job_id)
                    OR NOT EXISTS(SELECT FROM control.recovery_worker_checkpoint_removals m
                        WHERE m.checkpoint_id=c.checkpoint_id)))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_worker_checkpoints d
                WHERE d.checkpoint_id=ANY(keys)
                RETURNING d.checkpoint_id,d.job_id,d.checkpoint_id,1::bigint,
                    d.terminal_receipt,24576,false,NULL::jsonb;
            RETURN;
        END IF;
        IF kind='work_acceptance' THEN
            IF EXISTS(
                SELECT FROM control.recovery_work_acceptances c
                WHERE c.transaction_id=ANY(keys) AND NOT EXISTS(
                    -- A closed task never opens again.
                    SELECT FROM control.work_tasks t WHERE t.task_id=c.task_id
                        AND t.record->>'lifecycle' IN
                            ('completed','failed','cancelled','expired')))
            THEN RAISE EXCEPTION 'premature_relay_reclaim'; END IF;
            RETURN QUERY DELETE FROM control.recovery_work_acceptances d
                WHERE d.transaction_id=ANY(keys)
                RETURNING d.transaction_id,d.task_id,d.transaction_id,1::bigint,
                    d.terminal_receipt,24576,true,jsonb_build_object(
                        'decisionSha256',d.capsule->'afterDecisionSha256',
                        'requestSha256',d.capsule->'requestSha256',
                        'termsSha256',d.capsule->'acceptedTermsSha256',
                        'approvalSha256',encode(sha256(convert_to(
                            (d.capsule#>>'{approval,afterRecordSha256}')
                            ||(d.capsule#>>'{approval,bindingSha256}'),'UTF8')),'hex'));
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
        f"GRANT SELECT(disclosure_id,state,claim_id) ON control.disclosure_decisions TO {role}",
        f"GRANT SELECT(action_id,state) ON control.disclosure_sends TO {role}",
        f"GRANT SELECT(claim_id) ON control.configuration_claims TO {role}",
        f"GRANT SELECT(approval_id,record) ON control.approvals TO {role}",
        f"GRANT SELECT(action_id,goal_id,operation_id,record) ON control.work_attempts TO {role}",
        f"GRANT SELECT(goal_id,operation_id,record) ON control.work_searches TO {role}",
        f"GRANT SELECT(action_id,record) ON control.goal_work TO {role}",
        "GRANT EXECUTE ON FUNCTION control.relay_marker_subject(text,uuid),"
        "control.action_item_closed(text,uuid),"
        f"control.child_item_closed(text,uuid,jsonb) TO {role}",
    ):
        connection.exec_driver_sql(statement)


def downgrade() -> None:
    """Never claim that a deleted relay can come back."""
    raise RuntimeError("service_schema_downgrade_not_supported")
