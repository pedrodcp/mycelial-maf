"""Capture the local quarantine of a saved checkpoint (ticket 61).

The retention sweep refuses a checkpoint for good when the evidence for its bound
is missing. The publisher reserves an intent before that SQL and commits the
quarantine and its relay together. Without custody the quarantine still commits.
Its missing relay is the durable gap: the record follows later, and its relay then
keeps a permanent gap marker.
Nothing here removes state, moves a bound or permits a continuation.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from typing import Any, Literal
from uuid import UUID

from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.goals import timestamp
from mycelial.services.recovery_journal import (
    AppendReceipt,
    EntityRef,
    IntentRequest,
    JournalClient,
    WorkerCheckpointQuarantinedCapsule,
    verify_append_receipt,
    worker_checkpoint_quarantine_transaction_id,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.recovery_session_change_types import CheckpointState
from mycelial.services.recovery_work import (
    WorkCaptureProfile,
    require_work_profile,
    work_capture_profile,
)
from mycelial.services.recovery_worker_checkpoint import (
    _relay,
    _saved_creation,
    _verify,
    publish_checkpoint,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore, charge

MAX_BATCH = 64
MAX_PAGES = 16
RELAY_BYTES = 12288
REASON: Literal["source_evidence_missing"] = "source_evidence_missing"

_CAPTURED = (
    "(SELECT checkpoint_id FROM control.recovery_worker_checkpoints "
    "UNION SELECT subject FROM control.recovery_session_changes "
    "WHERE family='worker_checkpoints')"
)
_FAULTS = (ServiceFault, SQLAlchemyError, ValidationError, ValueError, TypeError, KeyError)


def _custody_lost(error: Exception) -> bool:
    return isinstance(error, ServiceFault) and error.code == "journal_unavailable"


@dataclass(frozen=True)
class _Prepared:
    """Hold the reserved facts; the quarantine row's own clock completes them."""

    facts: WorkerCheckpointQuarantinedCapsule
    intent: AppendReceipt


def captured_checkpoints(connection: Connection, keys: list[str]) -> set[str]:
    """Return which of these have a captured creation and no quarantine yet."""
    if not keys:
        return set()
    return set(
        connection.execute(
            text(
                f"SELECT r.checkpoint_id::text FROM {_CAPTURED} r "  # noqa: S608 -- fixed SQL.
                "WHERE r.checkpoint_id=ANY(CAST(:keys AS uuid[])) "
                "AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q "
                "WHERE q.kind='worker_checkpoints' AND q.record_key=r.checkpoint_id::text)"
            ),
            {"keys": keys},
        ).scalars()
    )


def _unknown(connection: Connection) -> list[UUID]:
    """Select captured checkpoints with an unknown source and no quarantine yet."""
    return list(
        connection.execute(
            text(
                "SELECT r.checkpoint_id FROM control.retention_candidates() c "  # noqa: S608
                f"JOIN {_CAPTURED} r ON r.checkpoint_id::text=c.record_key "
                "WHERE c.kind='checkpoint' AND NOT c.source_known "
                "AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q "
                "WHERE q.kind='worker_checkpoints' AND q.record_key=c.record_key) "
                "ORDER BY r.checkpoint_id LIMIT :limit"
            ),
            {"limit": MAX_BATCH},
        ).scalars()
    )


def _unrecorded(connection: Connection, after: UUID | None = None) -> list[UUID]:
    """Select captured quarantines that committed without any relay."""
    return list(
        connection.execute(
            text(
                f"SELECT r.checkpoint_id FROM {_CAPTURED} r "  # noqa: S608 -- fixed SQL.
                "JOIN control.retention_quarantine q ON q.kind='worker_checkpoints' "
                "AND q.record_key=r.checkpoint_id::text AND q.reason=:reason "
                "WHERE NOT EXISTS(SELECT 1 FROM control.recovery_worker_checkpoint_quarantines p "
                "WHERE p.checkpoint_id=r.checkpoint_id) "
                "AND (CAST(:after AS uuid) IS NULL OR r.checkpoint_id>CAST(:after AS uuid)) "
                "ORDER BY r.checkpoint_id LIMIT :limit"
            ),
            {"reason": REASON, "after": after, "limit": MAX_BATCH},
        ).scalars()
    )


def _unpublished(connection: Connection, after: UUID | None = None) -> list[UUID]:
    return list(
        connection.execute(
            text(
                "SELECT checkpoint_id FROM control.recovery_worker_checkpoint_quarantines "
                "WHERE terminal_receipt IS NULL "
                "AND (CAST(:after AS uuid) IS NULL OR checkpoint_id>CAST(:after AS uuid)) "
                "ORDER BY checkpoint_id LIMIT :limit"
            ),
            {"after": after, "limit": MAX_BATCH},
        ).scalars()
    )


def _bound_gap(connection: Connection) -> bool:
    """Report a changed bound that no published removal or quarantine has replaced."""
    return bool(
        connection.execute(
            text(
                "SELECT EXISTS(SELECT 1 FROM control.recovery_checkpoint_bound_gaps g "
                "WHERE NOT EXISTS(SELECT 1 FROM control.recovery_worker_checkpoint_removals m "
                "WHERE m.checkpoint_id=g.checkpoint_id) AND NOT EXISTS(SELECT 1 "
                "FROM control.recovery_worker_checkpoint_quarantines q "
                "WHERE q.checkpoint_id=g.checkpoint_id AND q.terminal_receipt IS NOT NULL))"
            )
        ).scalar_one()
    )


def require_recorded_bound(connection: Connection, checkpoint: UUID) -> None:
    """Deny a continuation while custody may hold a longer bound than this source.

    Expiry itself needs no custody. Only a checkpoint that is still live here
    depends on the record of the policy decrease that shortened it.
    """
    if connection.execute(
        text("SELECT control.checkpoint_bound_pending(:id)"), {"id": checkpoint}
    ).scalar_one():
        raise ServiceFault("journal_capture_pending")


def checkpoint_limits_pending(store: ControlStore) -> bool:
    """Report local limits that custody does not hold; never waits on custody."""
    with store.pools.ordinary.begin() as connection:
        if not require_work_profile(store, connection):
            return False
        return bool(
            _unknown(connection)
            or _unrecorded(connection)
            or _unpublished(connection)
            or _bound_gap(connection)
        )


def _facts(
    store: ControlStore, profile: WorkCaptureProfile, checkpoint: UUID
) -> WorkerCheckpointQuarantinedCapsule:
    """Name the published creation, publishing it first if it is still pending."""
    publish_checkpoint(store, checkpoint)
    with store.pools.ordinary.begin() as connection:
        relay = _relay(connection, checkpoint=checkpoint)
        if relay is not None:
            _verify(profile, relay)
    creation: Any
    source: Any
    if relay is not None:
        if relay.terminal is None:
            raise ServiceFault("journal_capture_pending")
        creation_hash, creation = relay.terminal.recordHash, relay.cap
        source = relay.cap
    else:
        creation_hash, creation = _saved_creation(store, checkpoint)
        source = creation.after
        if not isinstance(source, CheckpointState):
            raise ServiceFault("checkpoint_evidence_conflict", 409)
    facts = WorkerCheckpointQuarantinedCapsule(
        kind="worker_checkpoint_quarantined",
        intentHash="0" * 64,
        providerAgentId=profile.value.authorityRef.id,
        checkpointId=str(checkpoint),
        jobId=source.jobId,
        creationRecordHash=creation_hash,
        stateSha256=source.stateSha256,
        originalDeleteBy=source.deleteBy,
        reason=REASON,
        # Replaced by the quarantine row's clock; the binding leaves it out.
        quarantinedAt=source.createdAt,
    )
    if not facts.matches_creation(profile.value.authorityRef, creation):
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    return facts


def _reserve(store: ControlStore, profile: WorkCaptureProfile, checkpoint: UUID) -> _Prepared:
    """Reserve the one intent of this quarantine; an exact retry returns the same one."""
    facts = _facts(store, profile, checkpoint)
    with JournalClient(profile.path) as client:
        intent = client.reserve_intent(
            IntentRequest(
                transactionId=worker_checkpoint_quarantine_transaction_id(
                    profile.value.authorityRef, facts.checkpointId
                ),
                bindingSha256=facts.transition_binding(),
                scopes=["deletion"],
                entities=[EntityRef(family="worker_checkpoints", id=facts.checkpointId)],
            )
        )
    verify_append_receipt(profile.value, intent)
    return _Prepared(facts, intent)


def _sealed(connection: Connection, prepared: _Prepared) -> WorkerCheckpointQuarantinedCapsule:
    """Complete the capsule with the retained quarantine row's own clock."""
    recorded = connection.execute(
        text(
            "SELECT recorded_at FROM control.retention_quarantine "
            "WHERE kind='worker_checkpoints' AND record_key=:key AND reason=:reason"
        ),
        {"key": prepared.facts.checkpointId, "reason": REASON},
    ).scalar_one_or_none()
    if recorded is None:
        raise ServiceFault("checkpoint_evidence_conflict", 409)
    return WorkerCheckpointQuarantinedCapsule.model_validate(
        prepared.facts.model_dump()
        | {"intentHash": prepared.intent.recordHash, "quarantinedAt": timestamp(recorded)}
    )


def _lock(store: ControlStore, connection: Connection, profile: WorkCaptureProfile) -> None:
    connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
    if work_capture_profile(store, connection).sha256 != profile.sha256:
        raise ServiceFault("journal_identity_mismatch", 403)


def _denied(connection: Connection, checkpoint: UUID) -> bool:
    return (
        connection.execute(
            text(
                "SELECT 1 FROM control.retention_quarantine "
                "WHERE kind='worker_checkpoints' AND record_key=:key"
            ),
            {"key": str(checkpoint)},
        ).scalar_one_or_none()
        is not None
    )


def _quarantine(connection: Connection, checkpoint: UUID) -> None:
    """Add the denial row; at the hard storage cap SQL records its own gap instead."""
    connection.execute(
        text(
            "INSERT INTO control.retention_quarantine(kind,record_key,reason) "
            "VALUES ('worker_checkpoints',:key,:reason) ON CONFLICT(kind,record_key) DO NOTHING"
        ),
        {"key": str(checkpoint), "reason": REASON},
    )


def _insert_relay(
    connection: Connection, checkpoint: UUID, prepared: _Prepared, *, gap: bool
) -> None:
    """Retain one relay. Its charge may fail: a missing relay is retried, never lost.

    The charge is an ordinary one on purpose. A mandatory charge without custody
    leaves a permanent accounting gap, which stops all other work of the agent.
    """
    capsule = _sealed(connection, prepared)
    bind_quota_owner(connection, UUID(prepared.intent.transactionId), prepared.intent.bindingSha256)
    charge(connection, RELAY_BYTES, 0, admission=False)
    connection.execute(
        text(
            "INSERT INTO control.recovery_worker_checkpoint_quarantines"
            "(checkpoint_id,capture_gap,capsule,intent_receipt) "
            "VALUES(:id,:gap,CAST(:capsule AS jsonb),CAST(:intent AS jsonb))"
        ),
        {
            "id": checkpoint,
            "gap": gap,
            "capsule": capsule.model_dump_json(),
            "intent": prepared.intent.model_dump_json(),
        },
    )


def _restrict(
    store: ControlStore,
    profile: WorkCaptureProfile,
    checkpoint: UUID,
    prepared: _Prepared | None,
) -> None:
    """Commit the quarantine with its relay, or alone when nothing was reserved.

    The denial is mandatory, so it also commits alone when its relay cannot. If
    cleanup quarantined the checkpoint first, the relay is left to the gap path.
    """
    if prepared is not None:
        try:
            with store.pools.ordinary.begin() as connection:
                _lock(store, connection, profile)
                if _denied(connection, checkpoint):
                    return
                _quarantine(connection, checkpoint)
                if _denied(connection, checkpoint):
                    _insert_relay(connection, checkpoint, prepared, gap=False)
            return
        except _FAULTS:
            _restrict(store, profile, checkpoint, None)
            raise
    with store.pools.ordinary.begin() as connection:
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        _quarantine(connection, checkpoint)


def _record_gap(store: ControlStore, profile: WorkCaptureProfile, checkpoint: UUID) -> None:
    """Reserve and retain the relay of a quarantine that committed without one."""
    prepared = _reserve(store, profile, checkpoint)
    with store.pools.ordinary.begin() as connection:
        _lock(store, connection, profile)
        if (
            connection.execute(
                text(
                    "SELECT 1 FROM control.recovery_worker_checkpoint_quarantines "
                    "WHERE checkpoint_id=:id"
                ),
                {"id": checkpoint},
            ).scalar_one_or_none()
            is None
        ):
            _insert_relay(connection, checkpoint, prepared, gap=True)


def _stored(
    connection: Connection, profile: WorkCaptureProfile, checkpoint: UUID
) -> tuple[WorkerCheckpointQuarantinedCapsule, AppendReceipt]:
    """Authenticate the retained relay facts before custody or SQL uses them."""
    row = (
        connection.execute(
            text(
                "SELECT capsule,intent_receipt FROM "
                "control.recovery_worker_checkpoint_quarantines WHERE checkpoint_id=:id"
            ),
            {"id": checkpoint},
        )
        .mappings()
        .one()
    )
    capsule = WorkerCheckpointQuarantinedCapsule.model_validate(row["capsule"])
    intent = AppendReceipt.model_validate(row["intent_receipt"])
    verify_append_receipt(profile.value, intent)
    if (
        capsule.checkpointId != str(checkpoint)
        or intent.phase != "intent"
        or intent.recordHash != capsule.intentHash
        or intent.bindingSha256 != capsule.transition_binding()
        or intent.transactionId
        != worker_checkpoint_quarantine_transaction_id(
            profile.value.authorityRef, capsule.checkpointId
        )
    ):
        raise ServiceFault("journal_invalid_request", 400)
    return capsule, intent


def _publish(store: ControlStore, profile: WorkCaptureProfile, checkpoint: UUID) -> None:
    """Commit one retained relay to custody; never repeat or lift the quarantine."""
    with store.pools.ordinary.begin() as connection:
        capsule, intent = _stored(connection, profile, checkpoint)
    with JournalClient(profile.path) as client:
        terminal = client.commit_intent(intent, capsule)
    verify_append_receipt(profile.value, terminal)
    with store.pools.ordinary.begin() as connection:
        _lock(store, connection, profile)
        connection.execute(
            text(
                "UPDATE control.recovery_worker_checkpoint_quarantines "
                "SET terminal_receipt=CAST(:receipt AS jsonb) "
                "WHERE checkpoint_id=:id AND terminal_receipt IS NULL"
            ),
            {"id": checkpoint, "receipt": terminal.model_dump_json()},
        )


def _each(
    store: ControlStore,
    select: Callable[[Connection, UUID | None], list[UUID]],
    action: Callable[[UUID], None],
) -> tuple[bool, bool]:
    """Run bounded pages; report a failure and whether custody still answers."""
    failed = False
    after: UUID | None = None
    for _ in range(MAX_PAGES):
        try:
            with store.pools.ordinary.begin() as connection:
                batch = select(connection, after)
        except SQLAlchemyError:
            return True, True
        for checkpoint in batch:
            try:
                action(checkpoint)
            except _FAULTS as error:
                failed = True
                if _custody_lost(error):
                    return True, False
        if len(batch) < MAX_BATCH:
            break
        after = batch[-1]
    return failed, True


def capture_checkpoint_quarantines(store: ControlStore) -> None:
    """Quarantine captured checkpoints with an unknown source, then publish each record.

    One failed checkpoint never blocks another. After custody is lost, the rest of
    the batch commits its quarantines at once and leaves the records for a later run.
    """
    with store.pools.ordinary.begin() as connection:
        if not require_work_profile(store, connection):
            return
        profile = work_capture_profile(store, connection)
    failed, reachable = False, True
    unknown: list[UUID] = []
    try:
        with store.pools.ordinary.begin() as connection:
            unknown = _unknown(connection)
    except SQLAlchemyError:
        failed = True  # A slow scan must not hold back records that already exist.
    for checkpoint in unknown:
        prepared = None
        try:
            if reachable:
                prepared = _reserve(store, profile, checkpoint)
        except _FAULTS as error:
            failed, reachable = True, not _custody_lost(error)
        try:
            _restrict(store, profile, checkpoint, prepared)
        except _FAULTS:
            failed = True
    for select, action in ((_unrecorded, _record_gap), (_unpublished, _publish)):
        if reachable:
            lost, reachable = _each(store, select, partial(action, store, profile))
            failed = failed or lost
    if failed:
        raise ServiceFault("journal_capture_pending")
