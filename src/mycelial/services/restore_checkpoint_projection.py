"""Recover validated checkpoint controls and byte holds without saved state or authority.

Creation receipts describe historical source retention. They neither recover the
state bytes nor prove that a worker stopped or that a checkpoint remains usable.
Prepare all joins before replacing target rows so incomplete history preserves
the previous projection and its reservations.
"""

from __future__ import annotations

import copy
import hashlib
import time
from collections.abc import Iterator
from datetime import datetime
from typing import Any

import rfc8785

from mycelial.services.recovery_journal import MAX_SAFE, WorkerCheckpointCreatedCapsule
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault


def _conflict() -> ServiceFault:
    return ServiceFault("restore_projection_conflict", 409)


def _checkpoint_row(capsule: WorkerCheckpointCreatedCapsule) -> dict[str, Any]:
    """Reconstruct the signed source's safe DTO, never its private saved state."""
    record: dict[str, Any] = {
        "checkpointId": capsule.checkpointId,
        "agentId": capsule.providerAgentId,
        "jobId": capsule.jobId,
        "taskRef": capsule.taskRef.model_dump(),
        "operationId": capsule.operationId,
        "handlerRef": capsule.handlerRef.model_dump(),
        "stateRef": {
            "ownerAgentId": capsule.providerAgentId,
            "artifactId": capsule.checkpointId,
        },
        "stateSha256": capsule.stateSha256,
        "createdAt": capsule.createdAt,
        "validation": "validated",
        "validatorRef": capsule.validatorRef.model_dump(),
        "actionReceiptRefs": [ref.model_dump() for ref in capsule.actionReceiptRefs],
    }
    if hashlib.sha256(rfc8785.dumps(record)).hexdigest() != capsule.checkpointRecordSha256:
        raise _conflict()
    return {
        "checkpoint_id": capsule.checkpointId,
        "task_id": capsule.taskRef.taskId,
        "job_id": capsule.jobId,
        "input_sha256": capsule.inputSha256,
        "ledger_sha256": capsule.ledgerSha256,
        "profile_sha256": capsule.validatorRef.sha256,
        "delete_by": capsule.deleteBy,
        "consumed": False,
        "source_ids": capsule.sourceIds,
        "record": record,
    }


def _joined(expected: dict[str, Any], baseline: dict[str, Any]) -> dict[str, Any]:
    """Preserve already charged SQL, consumption and stricter or unknown deadlines."""
    for field, value in expected.items():
        if field in {"delete_by", "consumed"}:
            continue
        if baseline[field] is not None and baseline[field] != value:
            raise _conflict()
    if baseline["delete_by"] is not None and datetime.fromisoformat(
        baseline["delete_by"]
    ) > datetime.fromisoformat(expected["delete_by"]):
        raise _conflict()
    # Missing baseline values are uncertainty, not proof that a checkpoint is
    # unconsumed or that its original lifetime may be restored.
    return copy.deepcopy(baseline)


class CheckpointReplay:
    """Join confirmed creations once and retain conservative storage reservations."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Prepare verified creations against the registered baseline outside target SQL."""
        self._checkpoints: dict[str, dict[str, Any]] = {}
        self._new: set[str] = set()
        self._storage: dict[str, Any] | None = None
        affected = {
            signed.record.data.checkpointId
            for signed in snapshot.suffix
            if signed.record.phase == "commit"
            and isinstance(signed.record.data, WorkerCheckpointCreatedCapsule)
        }
        if not affected:
            return
        deadline = time.monotonic() + 300

        def guard() -> None:
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")

        authority = snapshot.journal.checkpoint.authorityRef
        if authority.kind != "agent":
            raise _conflict()
        baseline = snapshot.baseline.baseline
        checkpoints: dict[str, dict[str, Any]] = {}
        storage = None
        for family, row in baseline.iter_records():
            guard()
            if family == "worker_checkpoints":
                if row["checkpoint_id"] in checkpoints:
                    raise _conflict()
                checkpoints[row["checkpoint_id"]] = row
            elif family == "storage_usage":
                if storage is not None or row["singleton"] is not True:
                    raise _conflict()
                storage = copy.deepcopy(row)
            elif family == "instance" and row["instance_id"] != authority.id:
                raise _conflict()
        if storage is None or any(
            type(storage[field]) is not int or not 0 <= storage[field] <= MAX_SAFE
            for field in ("control_bytes", "payload_bytes")
        ):
            raise _conflict()
        intents: dict[str, int] = {}
        seen: set[str] = set()
        control_delta = payload_delta = control_floor = payload_floor = 0
        for signed in snapshot.journal.records:
            guard()
            record, capsule = signed.record, signed.record.data
            if record.phase == "intent":
                intents[str(record.transactionId)] = record.sequence
            elif record.phase == "commit" and isinstance(capsule, WorkerCheckpointCreatedCapsule):
                identifier = capsule.checkpointId
                if identifier in seen or capsule.providerAgentId != authority.id:
                    raise _conflict()
                seen.add(identifier)
                if identifier not in affected:
                    continue
                row = _checkpoint_row(capsule)
                if identifier in checkpoints:
                    self._checkpoints[identifier] = _joined(row, checkpoints[identifier])
                    continue
                if intents.get(str(record.transactionId), 0) <= baseline.manifest.headSequence:
                    raise ServiceFault("restore_checkpoint_replay_incomplete", 409)
                self._checkpoints[identifier] = row
                self._new.add(identifier)
                control_delta += capsule.controlChargeBytes
                payload_delta += capsule.stateBytes
                control_floor = max(control_floor, capsule.afterStorage.controlBytes)
                payload_floor = max(payload_floor, capsule.afterStorage.payloadBytes)
        if self._new:
            # Sum unique new charges once, then apply the observed aggregate
            # floor. Applying a floor per receipt could double count later SQL
            # already included in an earlier-published aggregate. No history
            # before the baseline cut is used to re-inflate its current usage.
            storage["control_bytes"] = max(storage["control_bytes"] + control_delta, control_floor)
            storage["payload_bytes"] = max(storage["payload_bytes"] + payload_delta, payload_floor)
            if max(storage["control_bytes"], storage["payload_bytes"]) > MAX_SAFE:
                raise ServiceFault("restore_projection_limit")
            self._storage = storage

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Preserve historical controls and holds without releasing worker capacity."""
        if family == "worker_checkpoints":
            return self._checkpoints.get(row["checkpoint_id"], row)
        if family == "storage_usage" and self._storage is not None:
            return self._storage
        return row

    def additions(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Emit only confirmed post-baseline creations, in deterministic order."""
        for identifier in sorted(self._new):
            yield "worker_checkpoints", self._checkpoints[identifier]
