"""Record stop intent before observing cessation; never infer rollback or remote stopping."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.commands import CommandLedger, CommandTarget
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body

if TYPE_CHECKING:
    from mycelial.services.work import WorkStore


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
        now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        view["cancellation"].update(state="requested", reason=reason, updatedAt=now)
        view.update(revision=view["revision"] + 1, updatedAt=now)
        if view["lifecycle"] == "open":
            view.update(progress="recovering", waitReasons=[])
            view.pop("readyAt", None)
        self.work._save_task(connection, task)

    def confirm(self, connection: Connection, task: dict[str, Any]) -> None:
        """Settle local stopping only after every recorded descendant has settled."""
        view = task["record"]
        self.children_state(connection, task)
        if view["cancellation"]["state"] == "none":
            return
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

    def children_state(self, connection: Connection, task: dict[str, Any]) -> None:
        """Aggregate every attempt, including unknown acceptance after a lost reply."""
        rows = connection.execute(
            text(
                "SELECT count(*),count(*) FILTER (WHERE a.record->>'childState' "
                "IN ('finished','never_accepted')) FROM control.work_attempts a "
                "JOIN control.work_searches s USING(goal_id,operation_id) "
                "WHERE s.record->'parentTaskRef'->>'taskId'=:task"
            ),
            {"task": str(task["task_id"])},
        ).one()
        task["record"]["cancellation"]["childrenStopState"] = (
            "none" if rows[0] == 0 else "confirmed" if rows[0] == rows[1] else "unconfirmed"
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
                view = task["record"]
                now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
                view["cancellation"].update(state="unconfirmed", updatedAt=now)
                view.update(revision=view["revision"] + 1, updatedAt=now)
                self.work._save_task(connection, task)
                return
            if job["state"] != "stopped" or "supervisorEvidenceRef" not in job:
                return
        request = self.work._load(connection, task["requester_id"], task["request_id"])
        self.work._release(connection, request)
        self.work._save(connection, request)
        self.confirm(connection, task)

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

        with self.store.pools.control.begin() as connection:
            require_launch_publication(self.store, connection, task)
        return result
