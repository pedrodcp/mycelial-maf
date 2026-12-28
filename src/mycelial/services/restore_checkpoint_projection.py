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
from datetime import datetime, timedelta
from typing import Any

import rfc8785

from mycelial.services.recovery_journal import (
    OriginalRetentionFloorCapsule,
    WorkerCheckpointCreatedCapsule,
    WorkerCheckpointQuarantinedCapsule,
    WorkerCheckpointStateRemovedCapsule,
)
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_storage_projection import StorageHolds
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

    def __init__(self, snapshot: RecoverySnapshot, storage_holds: StorageHolds) -> None:
        """Prepare verified creations against the registered baseline outside target SQL."""
        self._checkpoints: dict[str, dict[str, Any]] = {}
        self._new: set[str] = set()
        # Post-baseline state removals, already joined to their one creation by
        # the restore journal reader. They shorten the projected retention bound
        # only: the removed state is never recreated and storage holds stay held,
        # because a removal observation does not release recorded accounting.
        self._removed: dict[str, str] = {}
        # Post-baseline knowledge floors as (terminal sequence, seconds). The
        # operator reserves each floor before the SQL that shortens checkpoints.
        self._floors: list[tuple[int, int]] = []
        self._created: dict[str, int] = {}
        # Post-baseline quarantines, already joined to their one creation. Each
        # adds the source's own denial row and changes nothing else.
        self._quarantined: dict[str, str] = {}
        for signed in snapshot.suffix:
            removal = signed.record.data
            if signed.record.phase == "commit" and isinstance(
                removal, OriginalRetentionFloorCapsule
            ):
                self._floors.extend(
                    (signed.record.sequence, floor.maximumSeconds)
                    for floor in removal.floors
                    if floor.contentClass == "knowledge"
                )
            if signed.record.phase == "commit" and isinstance(
                removal, WorkerCheckpointStateRemovedCapsule
            ):
                if removal.checkpointId in self._removed:
                    raise _conflict()
                self._removed[removal.checkpointId] = removal.deleteBy
            if signed.record.phase == "commit" and isinstance(
                removal, WorkerCheckpointQuarantinedCapsule
            ):
                if removal.checkpointId in self._quarantined:
                    raise _conflict()
                self._quarantined[removal.checkpointId] = removal.quarantinedAt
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
        for family, row in baseline.iter_records():
            guard()
            if family == "worker_checkpoints":
                if row["checkpoint_id"] in checkpoints:
                    raise _conflict()
                checkpoints[row["checkpoint_id"]] = row
            elif family == "instance" and row["instance_id"] != authority.id:
                raise _conflict()
        intents: dict[str, int] = {}
        seen: set[str] = set()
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
                self._created[identifier] = intents[str(record.transactionId)]
                storage_holds.retain(
                    "worker_checkpoints",
                    identifier,
                    control=capsule.controlChargeBytes,
                    payload=capsule.stateBytes,
                    observed_control=capsule.afterStorage.controlBytes,
                    observed_payload=capsule.afterStorage.payloadBytes,
                )

    def _bound(self, row: dict[str, Any]) -> dict[str, Any]:
        """Apply observed floors and state removals; never extend a lifetime.

        A checkpoint that existed when the policy decrease committed has its
        intent before the floor's terminal. A baseline row precedes every floor
        here. A checkpoint created between the decrease and that terminal already
        carries the shorter bound, so applying the floor again changes nothing.
        """
        bounds = []
        removed = self._removed.get(row["checkpoint_id"])
        if removed is not None:
            bounds.append(removed)
        created = self._created.get(row["checkpoint_id"], 0)
        seconds = min(
            (maximum for sequence, maximum in self._floors if created < sequence), default=None
        )
        collected = (row.get("record") or {}).get("createdAt")
        if seconds is not None and collected is not None:
            try:
                bounds.append(
                    (datetime.fromisoformat(collected) + timedelta(seconds=seconds)).isoformat()
                )
            except OverflowError:
                pass  # A floor beyond the representable range shortens nothing.
        current = row.get("delete_by")
        for bound in bounds:
            if current is None or datetime.fromisoformat(bound) < datetime.fromisoformat(current):
                current = bound
        return row if current == row.get("delete_by") else {**row, "delete_by": current}

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Preserve historical controls and holds without releasing worker capacity."""
        if family == "worker_checkpoints":
            return self._bound(self._checkpoints.get(row["checkpoint_id"], row))
        if family == "retention_quarantine" and row["kind"] == "worker_checkpoints":
            # The baseline already holds this denial and its original clock.
            self._quarantined.pop(row["record_key"], None)
        return row

    def additions(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Emit only confirmed post-baseline creations and quarantines, in a fixed order."""
        for identifier in sorted(self._new):
            yield "worker_checkpoints", self._bound(self._checkpoints[identifier])
        for identifier in sorted(self._quarantined):
            yield (
                "retention_quarantine",
                {
                    "kind": "worker_checkpoints",
                    "record_key": identifier,
                    "recorded_at": self._quarantined[identifier],
                },
            )
