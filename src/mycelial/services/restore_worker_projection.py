"""Replay confirmed first launch controls without executing or reviving a worker session."""

from __future__ import annotations

import copy
import time
from collections.abc import Iterator
from typing import Any

from mycelial.services.recovery_journal import WorkerLaunchClaimedCapsule
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_storage_projection import StorageHolds
from mycelial.services.settings import ServiceFault


def _incomplete() -> ServiceFault:
    return ServiceFault("restore_worker_replay_incomplete", 409)


class WorkerLaunchReplay:
    """Join exact signed before/after states and keep all unknown running reservations."""

    def __init__(self, snapshot: RecoverySnapshot, storage: StorageHolds) -> None:
        """Prepare every source join outside target SQL; failures preserve the prior view."""
        self._jobs: dict[str, dict[str, Any]] = {}
        self._tasks: dict[str, dict[str, Any]] = {}
        self._requests: dict[tuple[str, str], dict[str, Any]] = {}
        self._capacity: dict[str, Any] | None = None
        self._new_jobs: set[str] = set()
        launches = [
            signed
            for signed in snapshot.suffix
            if signed.record.phase == "commit"
            and isinstance(signed.record.data, WorkerLaunchClaimedCapsule)
            and signed.record.data.controls is not None
        ]
        if not launches:
            return
        deadline = time.monotonic() + 300

        def guard() -> None:
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")

        authority = snapshot.journal.checkpoint.authorityRef
        if authority.kind != "agent":
            raise _incomplete()
        baseline = snapshot.baseline.baseline
        tasks: dict[str, dict[str, Any]] = {}
        requests: dict[tuple[str, str], dict[str, Any]] = {}
        jobs: dict[str, dict[str, Any]] = {}
        capacity = None
        for family, row in baseline.iter_records():
            guard()
            if family == "work_tasks":
                tasks[row["task_id"]] = row
            elif family == "work_requests":
                requests[row["requester_id"], row["request_id"]] = row
            elif family == "worker_jobs":
                jobs[row["job_id"]] = row
            elif family == "work_capacity":
                if capacity is not None:
                    raise _incomplete()
                capacity = copy.deepcopy(row)
            elif family == "instance" and row["instance_id"] != authority.id:
                raise _incomplete()
        intents = {
            str(s.record.transactionId): s.record.sequence
            for s in snapshot.journal.records
            if s.record.phase == "intent"
        }
        seen_jobs: set[str] = set()
        seen_tasks: set[str] = set()
        # Source SQL can publish terminals out of order. The owning trigger
        # increments its capacity revision on every mutation; any unaccounted
        # transition leaves a gap and refuses replacement.
        launches.sort(
            key=lambda signed: (
                signed.record.data.controls.beforeCapacityRevision
                if isinstance(signed.record.data, WorkerLaunchClaimedCapsule)
                and signed.record.data.controls is not None
                else -1
            )
        )
        for signed in launches:
            guard()
            cap = signed.record.data
            if (
                not isinstance(cap, WorkerLaunchClaimedCapsule)
                or cap.controls is None
                or cap.recovery is None
            ):
                raise _incomplete()
            identifier, task_id = cap.jobId, cap.taskRef.taskId
            if (
                identifier in seen_jobs
                or task_id in seen_tasks
                or cap.providerAgentId != authority.id
            ):
                raise _incomplete()
            seen_jobs.add(identifier)
            seen_tasks.add(task_id)
            before, after = cap.recovery.beforeTask, cap.controls.afterTask
            task = tasks.get(task_id)
            key = (before["requester_id"], before["request_id"])
            request = requests.get(key)
            if (
                task is None
                or request is None
                or request["task_id"] != task_id
                or request["decision"].get("taskRef") != cap.taskRef.model_dump()
            ):
                raise _incomplete()
            if task == after and identifier in jobs:
                job = jobs[identifier]
                if (
                    job["job"] != cap.controls.job
                    or job["session"] != cap.controls.session
                    or request["reserved"] is not False
                ):
                    raise _incomplete()
                # Source SQL was already in the protected snapshot. Its current
                # aggregate and authenticators are preserved, never recharged.
                continue
            if (
                task != before
                or identifier in jobs
                or request["reserved"] is not True
                or intents.get(str(signed.record.transactionId), 0)
                <= baseline.manifest.headSequence
            ):
                raise _incomplete()
            expected_capacity = {
                "singleton": True,
                "pending": cap.beforeCapacity.pending,
                "running": cap.beforeCapacity.running,
                "return_reserved": cap.beforeCapacity.returnReserved,
                "revision": cap.controls.beforeCapacityRevision,
            }
            if capacity != expected_capacity:
                raise _incomplete()
            capacity.update(
                pending=cap.afterCapacity.pending,
                running=cap.afterCapacity.running,
                return_reserved=cap.afterCapacity.returnReserved,
                revision=cap.controls.afterCapacityRevision,
            )
            self._tasks[task_id] = copy.deepcopy(after)
            self._requests[key] = {**copy.deepcopy(request), "reserved": False}
            self._jobs[identifier] = {
                "job_id": identifier,
                "task_id": task_id,
                "holder": cap.supervisorId,
                "coordinator_generation": cap.coordinatorGeneration,
                "session_sha256": None,
                "session_active": False,
                "result_id": cap.resultId,
                "delete_by": cap.inputDeleteBy,
                "job": copy.deepcopy(cap.controls.job),
                "session": copy.deepcopy(cap.controls.session),
            }
            self._new_jobs.add(identifier)
            storage.retain(
                "worker_jobs",
                identifier,
                control=cap.controls.controlChargeBytes,
                payload=cap.controls.payloadChargeBytes,
                observed_control=cap.controls.afterStorage.controlBytes,
                observed_payload=cap.controls.afterStorage.payloadBytes,
            )
        if self._new_jobs:
            self._capacity = capacity

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Change only confirmed launch bookkeeping; the publisher revokes every session."""
        if family == "work_tasks":
            return self._tasks.get(row["task_id"], row)
        if family == "work_requests":
            return self._requests.get((row["requester_id"], row["request_id"]), row)
        if family == "work_capacity" and self._capacity is not None:
            return self._capacity
        return row

    def additions(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield only newly confirmed post-cut jobs with no channel authenticator."""
        for identifier in sorted(self._new_jobs):
            yield "worker_jobs", self._jobs[identifier]
