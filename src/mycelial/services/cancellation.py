"""Record stop intent before observing cessation; never infer rollback or remote stopping.

Ticket 46 (S2/S3) captures each cancellation intent and settlement as a closed
``TaskCancellationState`` with independent custody. Intent is a mandatory
restriction: it commits during custody outage with a durable gap so dependent
reads stay denied. Settlement is never mandatory: while custody or an earlier
change is pending it is deferred and the capacity hold stays in place.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, RowMapping, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.commands import CommandLedger, CommandTarget
from mycelial.services.contracts import validate_record
from mycelial.services.recovery_child_change_types import (
    CHILD_OPERATIONS,
    ChildFamily,
    ChildOperation,
    ChildState,
    DelegationState,
    TaskCancellationState,
    mandatory_rule,
)
from mycelial.services.recovery_child_changes import MAX_HISTORY_SUBJECTS, PreparedChild
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore
    from mycelial.services.work import WorkStore

TASK_FAMILY: ChildFamily = "work_tasks"
ATTEMPT_FAMILY: ChildFamily = "work_attempts"
# Child states that may count as stopped, and only from a published S1/N5 record.
STOPPED_CHILD_STATES = frozenset({"finished", "never_accepted"})
# Only the S1 observation and the N5 no-claim stop intent may establish a stopped child.
CHILD_STOP_OPERATIONS = frozenset({"child_observed", "child_stop_intent"})
_RELAY_COLUMNS = "change_id,family,subject,profile_sha256,capsule,intent_receipt,terminal_receipt"


@dataclass(frozen=True)
class ChildStep:
    """One owning child change between its reserved intent and its relay or gap.

    ``prepared`` is ``None`` only for a mandatory restriction whose closed facts
    could not be represented; that change still commits and leaves a gap.
    """

    family: ChildFamily
    subject: UUID
    key: UUID
    prepared: PreparedChild | None
    mandatory: bool


def change_key(subject: UUID, operation: ChildOperation, before: ChildState) -> UUID:
    """Derive a stable change identity so an exact retry reuses the same intent."""
    canonical = rfc8785.dumps(before.model_dump(mode="json", exclude_none=True))
    return uuid5(subject, f"{operation}:{hashlib.sha256(canonical).hexdigest()}")


def begin_child_change(
    store: ControlStore,
    connection: Connection,
    operation: ChildOperation,
    subject: UUID,
    before: Callable[[], ChildState],
    *,
    fallback: str,
    lock: Callable[[], None] | None = None,
) -> ChildStep | None:
    """Reserve custody before the owning mutation; ``None`` keeps legacy behaviour.

    ``lock`` runs only while capture is active. It pins the owning row and
    rejects a concurrent change so two contenders never record one before state
    twice. Mandatory operations never fail on custody; ordinary ones raise.
    """
    capture = store.child
    if not capture.active(connection):
        return None
    if lock is not None:
        lock()
    family = CHILD_OPERATIONS[operation][0]
    mandatory = mandatory_rule(operation) == "always"
    try:
        state = before()
    except ValidationError:
        if not mandatory:
            raise ServiceFault("journal_invalid_request", 400) from None
        # Unrepresentable legacy facts still restrict, with explicit pending proof.
        return ChildStep(family, subject, uuid5(subject, f"{operation}:gap:{fallback}"), None, True)
    key = change_key(subject, operation, state)
    prepared = capture.prepare(connection, operation, subject, key, state)
    if prepared is None:
        return None
    return ChildStep(family, subject, key, prepared, prepared.mandatory)


def complete_child_change(
    store: ControlStore,
    connection: Connection,
    step: ChildStep | None,
    after: Callable[[], ChildState],
    *,
    gap_requester: UUID | None = None,
) -> None:
    """Commit the relay, or a durable gap for a mandatory restriction, in the owning SQL.

    ``gap_requester`` is set only for a peer-originated change on a subject
    without an owning row (the N3 tombstone). Its gap is then admitted within
    the requester and global gap bounds, or refused with a retryable fault that
    rolls the owning transaction back; see ``ChildCapture.retain_gap``.
    """
    if step is None:
        return
    capture = store.child
    gap_owner: dict[str, UUID] = {} if gap_requester is None else {"requester": gap_requester}
    if step.prepared is None:
        capture.retain_gap(connection, step.family, step.subject, step.key, **gap_owner)
        return
    try:
        if gap_requester is None:
            capture.save(connection, step.prepared, after())
        else:
            capture.save(connection, step.prepared, after(), gap_requester=gap_requester)
    except (ValidationError, ServiceFault) as error:
        if not step.mandatory or error_is_gap_refusal(error, gap_requester):
            if isinstance(error, ValidationError):
                raise ServiceFault("journal_invalid_request", 400) from None
            raise
        # A mandatory restriction never rolls back because its proof failed.
        capture.retain_gap(connection, step.family, step.subject, step.key, **gap_owner)


def error_is_gap_refusal(error: Exception, gap_requester: UUID | None) -> bool:
    """Tell a refused peer gap apart from a proof failure that must still gap.

    A capacity refusal of a peer-originated unknown-subject gap must propagate
    so the owning transaction rolls back; retrying it as another gap would let
    the refusal itself mint one.
    """
    return (
        gap_requester is not None
        and isinstance(error, ServiceFault)
        and error.code == "journal_capacity_exceeded"
    )


def step_needs_gap(step: ChildStep | None) -> bool:
    """Say whether a reserved step already knows it can only commit with a gap."""
    return step is not None and (step.prepared is None or step.prepared.receipt is None)


def task_cancellation_state(task: dict[str, Any]) -> TaskCancellationState:
    """Project only closed task lifecycle and cancellation facts; no task content."""
    view = task["record"]
    cancellation = view["cancellation"]
    state = cancellation["state"]
    return TaskCancellationState(
        taskId=str(task["task_id"]),
        requesterId=str(task["requester_id"]),
        requestId=str(task["request_id"]),
        revision=view["revision"],
        lifecycle=view["lifecycle"],
        cancellationState=state,
        reason=None if state == "none" else cancellation.get("reason"),
        cancellationUpdatedAt=cancellation["updatedAt"],
        childrenStopState=cancellation["childrenStopState"],
        updatedAt=view["updatedAt"],
    )


def child_attempts(connection: Connection, task: UUID, limit: int) -> list[RowMapping]:
    """List a parent task's delegated attempts in a bounded, stable order."""
    return list(
        connection.execute(
            text(
                "SELECT a.action_id,a.record->>'childState' AS child_state "
                "FROM control.work_attempts a "
                "JOIN control.work_searches s USING(goal_id,operation_id) "
                "WHERE s.record->'parentTaskRef'->>'taskId'=:task "
                "ORDER BY a.action_id LIMIT :limit"
            ),
            {"task": str(task), "limit": limit},
        ).mappings()
    )


class TaskCancellation:
    """Serialize stop intent with starts, broker claims, input and terminal outcomes."""

    def __init__(self, work: WorkStore) -> None:
        """Bind the installed work store; received JSON supplies no authority."""
        self.work, self.store = work, work.store

    def load(self, connection: Connection, task: UUID) -> dict[str, Any]:
        """Find a provider-owned task after the caller has established owner authority."""
        sender = connection.execute(
            text("SELECT requester_id FROM control.work_tasks WHERE task_id=:task"), {"task": task}
        ).scalar_one_or_none()
        if sender is None:
            raise ServiceFault("not_found", 404)
        # The relationship-scoped loader supplies the same safe missing-record error.
        return self.work._task_row(connection, sender, task)

    def _lock(self, connection: Connection, task: dict[str, Any]) -> None:
        """Pin the task row and reject a change that another owner already committed."""
        stored = connection.execute(
            text(
                "SELECT CAST(record->>'revision' AS bigint) FROM control.work_tasks "
                "WHERE task_id=:task FOR UPDATE"
            ),
            {"task": task["task_id"]},
        ).scalar_one_or_none()
        if stored != task["record"]["revision"]:
            raise ServiceFault("conflict", 409)

    def begin_change(
        self, connection: Connection, task: dict[str, Any], operation: ChildOperation
    ) -> ChildStep | None:
        """Reserve S2/S3 custody for this task before its record changes."""
        return begin_child_change(
            self.store,
            connection,
            operation,
            UUID(str(task["task_id"])),
            lambda: task_cancellation_state(task),
            fallback=str(task["record"]["revision"]),
            lock=lambda: self._lock(connection, task),
        )

    def complete_change(
        self, connection: Connection, task: dict[str, Any], step: ChildStep | None
    ) -> None:
        """Record the saved task cancellation state in the same transaction."""
        complete_child_change(self.store, connection, step, lambda: task_cancellation_state(task))

    def _begin_settlement(
        self, connection: Connection, task: dict[str, Any]
    ) -> tuple[bool, ChildStep | None]:
        """Defer settlement while custody or an earlier task change is pending.

        Settlement is never a mandatory restriction. Deferring it keeps the
        cancellation intent and the capacity hold, which is the safe direction,
        and does not abort the caller's transaction (for example the expiry loop).
        """
        try:
            return True, self.begin_change(connection, task, "task_cancel_settled")
        except ServiceFault:
            return False, None

    def request(self, connection: Connection, task: dict[str, Any], reason: str) -> None:
        """Persist only intent; a 202 response cannot attest that execution stopped."""
        if reason not in {
            "owner_cancelled",
            "requester_cancelled",
            "goal_cancelled",
            "security_restricted",
        }:
            raise ServiceFault("invalid_request", 400)
        self.work._advance_task(connection, task)
        view = task["record"]
        self.children_state(connection, task)
        if view["lifecycle"] in {"completed", "failed", "cancelled"} and view["cancellation"][
            "childrenStopState"
        ] in {"none", "confirmed"}:
            return
        if view["cancellation"]["state"] != "none":
            return
        # S2: mandatory intent; custody outage leaves a gap instead of blocking it.
        step = self.begin_change(connection, task, "task_cancel_requested")
        now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        view["cancellation"].update(state="requested", reason=reason, updatedAt=now)
        view.update(revision=view["revision"] + 1, updatedAt=now)
        if view["lifecycle"] == "open":
            view.update(progress="recovering", waitReasons=[])
            view.pop("readyAt", None)
        self.work._save_task(connection, task)
        self.complete_change(connection, task, step)

    def confirm(self, connection: Connection, task: dict[str, Any]) -> None:
        """Settle local stopping only after every recorded descendant has settled."""
        self.children_state(connection, task)
        if task["record"]["cancellation"]["state"] == "none":
            return
        allowed, step = self._begin_settlement(connection, task)
        if allowed:
            self._confirm(connection, task, step)

    def _confirm(
        self, connection: Connection, task: dict[str, Any], step: ChildStep | None
    ) -> None:
        view = task["record"]
        now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        children_stopped = view["cancellation"]["childrenStopState"] in {"none", "confirmed"}
        view["cancellation"].update(
            state="confirmed" if children_stopped else "unconfirmed", updatedAt=now
        )
        if children_stopped and view["lifecycle"] == "open":
            view.update(lifecycle="cancelled", outcomeReason="cancelled")
            for key in ("progress", "waitReasons", "readyAt"):
                view.pop(key, None)
        view.update(revision=view["revision"] + 1, updatedAt=now)
        self.work._save_task(connection, task)
        self.complete_change(connection, task, step)

    def children_state(self, connection: Connection, task: dict[str, Any]) -> None:
        """Aggregate every attempt, including unknown acceptance after a lost reply.

        With child capture active a descendant counts as stopped only from its
        published, authenticated S1 (or N5 no-claim) record for this parent. A
        pending, gapped or unauthenticated record keeps the parent unconfirmed.
        """
        cancellation = task["record"]["cancellation"]
        if not self.store.child.active(connection):
            rows = connection.execute(
                text(
                    "SELECT count(*),count(*) FILTER (WHERE a.record->>'childState' "
                    "IN ('finished','never_accepted')) FROM control.work_attempts a "
                    "JOIN control.work_searches s USING(goal_id,operation_id) "
                    "WHERE s.record->'parentTaskRef'->>'taskId'=:task"
                ),
                {"task": str(task["task_id"])},
            ).one()
            cancellation["childrenStopState"] = (
                "none" if rows[0] == 0 else "confirmed" if rows[0] == rows[1] else "unconfirmed"
            )
            return
        parent = str(task["task_id"])
        attempts = child_attempts(connection, task["task_id"], MAX_HISTORY_SUBJECTS + 1)
        if not attempts:
            cancellation["childrenStopState"] = "none"
        elif len(attempts) > MAX_HISTORY_SUBJECTS:
            # A bounded check denies rather than confirming a truncated prefix.
            cancellation["childrenStopState"] = "unconfirmed"
        else:
            stopped = all(
                attempt["child_state"] in STOPPED_CHILD_STATES
                and self._published_stop(
                    connection, attempt["action_id"], parent, attempt["child_state"]
                )
                for attempt in attempts
            )
            cancellation["childrenStopState"] = "confirmed" if stopped else "unconfirmed"

    def _published_stop(
        self, connection: Connection, action: UUID, parent: str, child_state: str
    ) -> bool:
        """Confirm one child only from its latest published delegation record."""
        capture = self.store.child
        if capture.pending(connection, ATTEMPT_FAMILY, action):
            return False
        row = (
            connection.execute(
                text(
                    f"SELECT {_RELAY_COLUMNS} FROM control.recovery_child_changes "  # noqa: S608
                    "WHERE family=:family AND subject=:subject "
                    "AND capsule->'after'->>'kind'='delegation' ORDER BY ordinal DESC LIMIT 1"
                ),
                {"family": ATTEMPT_FAMILY, "subject": action},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            return False
        try:
            relay = capture._validate_relay(row, capture._profile(connection))
        except ServiceFault:
            return False
        after = relay.capsule.after
        return (
            relay.terminal is not None
            and relay.capsule.plan.operation in CHILD_STOP_OPERATIONS
            and isinstance(after, DelegationState)
            and after.parentTaskId == parent
            and after.childState == child_state
        )

    def settle_pending(self, connection: Connection, task: dict[str, Any]) -> None:
        """Close never-launched work under the same lock that guards every launch intent."""
        if task["record"]["cancellation"]["state"] not in {"requested", "unconfirmed"}:
            return
        job = connection.execute(
            text("SELECT job FROM control.worker_jobs WHERE task_id=:task"),
            {"task": task["task_id"]},
        ).scalar_one_or_none()
        if job is not None:
            if job["state"] == "lost":
                allowed, step = self._begin_settlement(connection, task)
                if not allowed:
                    return
                view = task["record"]
                now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
                view["cancellation"].update(state="unconfirmed", updatedAt=now)
                view.update(revision=view["revision"] + 1, updatedAt=now)
                self.work._save_task(connection, task)
                self.complete_change(connection, task, step)
                return
            if job["state"] != "stopped" or "supervisorEvidenceRef" not in job:
                return
        # S3 custody is reserved before the request hold is released, so a
        # deferred settlement never frees capacity on its own.
        self.children_state(connection, task)
        allowed, step = self._begin_settlement(connection, task)
        if not allowed:
            return
        request = self.work._load(connection, task["requester_id"], task["request_id"])
        self.work._release(connection, request)
        self.work._save(connection, request)
        self._confirm(connection, task, step)

    def view(self, connection: Connection, task: dict[str, Any]) -> dict[str, Any]:
        """Expose possible external effects independently of local and child stopping.

        The broker response and installed authoritative reconciliation remain
        separate. A recorded request with no dispatch claim cannot have sent an
        effect. No worker/peer response can supply trusted reconciliation.
        """
        result = dict(task["record"])
        self.children_state(connection, task)
        result["cancellation"] = dict(task["record"]["cancellation"])
        possible = connection.execute(
            text(
                "SELECT 1 FROM control.broker_actions WHERE task_id=:task "
                "AND claim_id IS NOT NULL AND NOT EXISTS "
                "(SELECT 1 FROM control.action_reconciliations r "
                "WHERE r.action_id=broker_actions.action_id "
                "AND r.request_sha256=broker_actions.request_sha256) LIMIT 1"
            ),
            {"task": task["task_id"]},
        ).scalar_one_or_none()
        known = connection.execute(
            text(
                "SELECT 1 FROM control.action_reconciliations r "
                "JOIN control.broker_actions a USING(action_id) WHERE a.task_id=:task "
                "AND r.request_sha256=a.request_sha256 "
                "AND r.receipt->>'effectState'='confirmed_applied' LIMIT 1"
            ),
            {"task": task["task_id"]},
        ).scalar_one_or_none()
        result["externalEffectState"] = (
            "unknown"
            if possible is not None
            else "confirmed_applied"
            if known is not None
            else "none"
        )
        validate_record("TaskView", result)
        return result

    def command(
        self, identity: AuthenticatedIdentity, task: UUID, content: bytes
    ) -> dict[str, Any]:
        """Use the reserved owner control lane with exact command/revision deduplication."""
        body = decode_body(content)
        validate_record("TaskControlCommand", body)
        retained: dict[str, Any] = {}

        def revision(connection: Connection) -> int:
            retained.update(self.load(connection, task))
            return int(retained["record"]["revision"])

        def mutate(connection: Connection) -> dict[str, Any]:
            self.request(connection, retained, "owner_cancelled")
            return self.view(connection, retained)

        result = CommandLedger(self.store, safety=True).execute(
            identity,
            CommandTarget(
                "POST",
                f"/v1/owner/agents/{self.store.settings.instance_id}/tasks/{task}/commands",
                "owner:task:manage",
                UUID(self.store.settings.instance_id),
                {"taskId": task},
            ),
            content,
            lock_revision=revision,
            mutate=mutate,
        )
        # Safety cancellation commits even when historical launch/stop publication
        # is pending. Its returned TaskView must not acknowledge an unpublished
        # completion; exact command retries pass the same response barrier.
        from mycelial.services.recovery_worker_launch import require_launch_publication

        # S2: the intent terminal is published before the response acknowledges it.
        self.store.child.publish_scope(TASK_FAMILY, task)
        with self.store.pools.control.begin() as connection:
            require_launch_publication(self.store, connection, task)
            self.store.child.require(connection, TASK_FAMILY, task)
        return result
