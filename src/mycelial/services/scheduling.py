"""Observe ready work in bounded rotating batches and rank durable waiting state.

The scheduler owns no authority: every start independently rechecks inputs,
activation, policy, approvals, live membership, deadlines and capacity. Unknown
jobs remain reserved and are never candidates for another launch.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.scheduling import MAX_OBSERVATION_GAP, ReadyWaiting, scheduling_order
from mycelial.schema_validation import validate_instance
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.work import timestamp

if TYPE_CHECKING:
    from mycelial.services.workers import WorkerStore


class WorkScheduler:
    """Keep restart-stable owner order, independently of slow capability execution."""

    def __init__(self, workers: WorkerStore) -> None:
        """Bind only installed worker authority; callers cannot submit ranking facts."""
        self.workers = workers
        self.work, self.store = workers.work, workers.store
        self.after: UUID | None = None
        self.active_microseconds = 0
        self.last_tick: float | None = None

    @staticmethod
    def _waiting(row: Any) -> ReadyWaiting:
        return ReadyWaiting(
            base_priority=row["base_priority"],
            eligible_microseconds=row["eligible_microseconds"],
            ready_at=row["ready_at"],
            observed_at=row["observed_at"],
            observer=row["observer"],
            active_microseconds=row["active_microseconds"],
            priority_ceiling=row["priority_ceiling"],
            priority_age_seconds=row["priority_age_seconds"],
        )

    def observe(self, connection: Connection, task: dict[str, Any], ready: bool) -> None:
        """Serialize observations with admission/start/expiry under the storage lock."""
        generation = self.work.fence(connection, None)
        limits = self.work.policy.limits(connection)
        if ready:
            self.work.require_capacity_accounting(connection)
        connection.execute(
            text(
                "INSERT INTO control.task_scheduling(task_id,base_priority,priority_ceiling,"
                "priority_age_seconds) VALUES (:task,:priority,:ceiling,:age) "
                "ON CONFLICT DO NOTHING"
            ),
            {
                "task": task["task_id"],
                "priority": limits["priorityDefault"],
                "ceiling": limits["priorityCeiling"],
                "age": limits["priorityAgeSeconds"],
            },
        )
        row = (
            connection.execute(
                text("SELECT * FROM control.task_scheduling WHERE task_id=:task FOR UPDATE"),
                {"task": task["task_id"]},
            )
            .mappings()
            .one()
        )
        now = datetime.now(UTC)
        view = task["record"]
        ready = (
            ready
            and view["lifecycle"] == "open"
            and view["progress"] not in {"running", "recovering"}
        )
        waiting = self._waiting(row).observe(
            ready,
            now,
            f"{self.workers.holder}:{generation}",
            active_microseconds=self.active_microseconds,
        )
        connection.execute(
            text(
                "UPDATE control.task_scheduling SET eligible_microseconds=:earned,"
                "ready_at=:ready,observed_at=:observed,observer=:observer,"
                "active_microseconds=:active "
                "WHERE task_id=:task"
            ),
            {
                "task": task["task_id"],
                "earned": waiting.eligible_microseconds,
                "ready": waiting.ready_at,
                "observed": now,
                "observer": waiting.observer,
                "active": self.active_microseconds,
            },
        )
        if view["lifecycle"] != "open" or view["progress"] in {"running", "recovering"}:
            return
        progress = "ready" if ready else "waiting"
        reasons = (
            []
            if ready
            else ["input_missing" if not task["input_received"] else "authority_unavailable"]
        )
        ready_at = timestamp(waiting.ready_at) if waiting.ready_at is not None else None
        if (
            view["progress"] != progress
            or view["waitReasons"] != reasons
            or view.get("readyAt") != ready_at
        ):
            view.update(
                progress=progress,
                waitReasons=reasons,
                updatedAt=timestamp(now),
                revision=view["revision"] + 1,
            )
            view.pop("readyAt", None)
            if ready_at is not None:
                view["readyAt"] = ready_at
            self.work._save_task(connection, task)

    def probe(self, task_id: UUID) -> None:
        """Perform expensive validation and online membership outside the storage lock."""
        try:
            with self.store.pools.ordinary.begin() as connection:
                generation = self.work.fence(connection, None)
                self.work.policy._lock_authority(connection)
                task, request = self.workers._task(connection, task_id)
                self.work._advance_task(connection, task)
                handler, _ = self.workers._requirements(connection, task, request, pinned=False)
            handler.process.content()
            validate_instance(handler.registration["inputSchema"], task["input"], subject=task_id)
            permit = self.work._membership(task["requester_id"])
            with self.store.pools.ordinary.begin() as connection:
                self.work.fence(connection, generation)
                self.work.policy._lock_authority(connection)
                task, request = self.workers._task(connection, task_id)
                self.workers._requirements(connection, task, request, pinned=False)
                self.work._current(connection, permit)
                self.observe(connection, task, True)
        except ServiceFault:
            with self.store.pools.ordinary.begin() as connection:
                self.work.fence(connection, None)
                self.work.policy._lock_authority(connection)
                task, _ = self.workers._task(connection, task_id)
                self.work._advance_task(connection, task)
                self.observe(connection, task, False)

    def candidates(self) -> list[UUID]:
        """Rotate prerequisites so blocked early IDs cannot starve later work.

        Scan at most four tasks per tick. Selection is a separate indexed bounded
        query over all observed ready work; authority is rechecked at each start.
        """
        previous_active = self.active_microseconds
        now = time.monotonic()
        if self.last_tick is not None:
            elapsed = now - self.last_tick
            if 0 <= elapsed <= MAX_OBSERVATION_GAP.total_seconds():
                self.active_microseconds += int(elapsed * 1000000)
        self.last_tick = now
        try:
            return self._scan()
        except ServiceFault, SQLAlchemyError:
            # Failed ticks cannot make an unobserved outage earn credit. A
            # partial scan may conservatively lose time, never invent it.
            self.active_microseconds = previous_active
            self.last_tick = None
            raise

    def _scan(self) -> list[UUID]:
        """Observe a finite batch and select from all previously observed ready work."""
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            tasks = (
                connection.execute(
                    text(
                        "SELECT t.task_id FROM control.work_tasks t "
                        "WHERE record->>'lifecycle'='open' "
                        "AND NOT EXISTS (SELECT 1 FROM control.worker_jobs j "
                        "WHERE j.task_id=t.task_id) "
                        "AND (CAST(:after AS uuid) IS NULL OR t.task_id>CAST(:after AS uuid)) "
                        "ORDER BY t.task_id LIMIT 4"
                    ),
                    {"after": self.after},
                )
                .scalars()
                .all()
            )
        for task in tasks:
            self.after = task
            self.probe(task)
        if len(tasks) < 4:
            # A short page is the end. The next tick starts at the first task, and
            # a new task with an earlier ID does not wait for an empty page.
            self.after = None
        with self.store.pools.ordinary.begin() as connection:
            self.work.fence(connection, None)
            self.work.policy._lock_authority(connection)
            self.work.require_capacity_accounting(connection)
            rows = (
                connection.execute(
                    text(
                        "SELECT s.* FROM control.task_scheduling s "
                        "JOIN control.work_tasks t USING(task_id) "
                        "WHERE s.ready_at IS NOT NULL AND record->>'lifecycle'='open' "
                        "AND NOT EXISTS (SELECT 1 FROM control.worker_jobs j "
                        "WHERE j.task_id=t.task_id) "
                        "ORDER BY LEAST(priority_ceiling,"
                        "base_priority+eligible_microseconds/1000000/priority_age_seconds) DESC,"
                        "ready_at,task_id LIMIT 4"
                    )
                )
                .mappings()
                .all()
            )
            return [
                task
                for task, _ in sorted(
                    ((row["task_id"], self._waiting(row)) for row in rows), key=scheduling_order
                )
            ]

    def _new_waiting(self, connection: Connection) -> ReadyWaiting:
        limits = self.work.policy.limits(connection)
        return ReadyWaiting(
            base_priority=limits["priorityDefault"],
            priority_ceiling=limits["priorityCeiling"],
            priority_age_seconds=limits["priorityAgeSeconds"],
        )

    def read(self, identity: AuthenticatedIdentity, task_id: UUID | None = None) -> dict[str, Any]:
        """Use reserved owner read capacity; reads never accrue waiting time or grant authority."""
        with self.store.pools.control.begin() as connection:
            self.work.policy._lock_authority(connection)
            self.store.authorize(
                connection, identity.principal_id, "owner:records:read", identity.receiver_id
            )
            self.store.assert_identity_current(connection, identity)
            now = datetime.now(UTC)
            if task_id is not None:
                task, _ = self.workers._task(connection, task_id)
                row = (
                    connection.execute(
                        text("SELECT * FROM control.task_scheduling WHERE task_id=:task"),
                        {"task": task_id},
                    )
                    .mappings()
                    .one_or_none()
                )
                waiting = self._waiting(row) if row is not None else self._new_waiting(connection)
                if task["record"]["lifecycle"] != "open" or task["record"]["progress"] != "ready":
                    waiting = waiting.observe(
                        False, waiting.observed_at or now, waiting.observer or ""
                    )
                result = waiting.snapshot(task["record"]["taskRef"], now)
                validate_record("SchedulingSnapshot", result)
                return result
            capacity = (
                connection.execute(text("SELECT * FROM control.work_capacity")).mappings().one()
            )
            limits = self.work.policy.limits(connection)
            uncertain = connection.execute(
                text("SELECT count(*) FROM control.worker_jobs WHERE job->>'state'='lost'")
            ).scalar_one()
            result = dict(
                agentId=self.store.settings.instance_id,
                revision=capacity["revision"],
                observedAt=timestamp(now),
                pendingLimit=limits["pendingTaskLimit"],
                pendingUsed=capacity["pending"],
                returnReservations=capacity["return_reserved"],
                runningLimit=limits["runningTaskLimit"],
                runningUsed=capacity["running"],
                uncertainRunning=uncertain,
            )
            validate_record("CapacitySnapshot", result)
            return result
