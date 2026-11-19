"""Check that restore projections only narrow restored authority."""

from __future__ import annotations

import copy
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.services.recovery_journal import WorkerCheckpointStateRemovedCapsule
from mycelial.services.restore_checkpoint_projection import CheckpointReplay
from mycelial.services.restore_denials import expire_restored_authority, revoke_restored_credentials
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_storage_projection import StorageHolds
from mycelial.services.settings import ServiceFault

REVOKED = datetime(2026, 11, 19, 12, 0, tzinfo=UTC)
LATER = (REVOKED + timedelta(hours=2)).isoformat()
EARLIER = (REVOKED - timedelta(hours=2)).isoformat()


def _approval(state: str, expires: str | None) -> dict[str, Any]:
    return {"approval_id": str(uuid4()), "record": {"state": state, "expiresAt": expires}}


@pytest.mark.parametrize("state", ["pending", "granted"])
def test_live_restored_approval_expires_at_local_revocation(state: str) -> None:
    row = _approval(state, LATER)
    expire_restored_authority("approvals", row, REVOKED)
    assert row["record"] == {"state": "expired", "expiresAt": REVOKED.isoformat()}


def test_open_ended_approval_ends_at_local_revocation() -> None:
    row = _approval("granted", None)
    expire_restored_authority("approvals", row, REVOKED)
    assert row["record"] == {"state": "expired", "expiresAt": REVOKED.isoformat()}


@pytest.mark.parametrize("state", ["consumed", "revoked", "expired"])
def test_spent_or_ended_approval_keeps_its_state(state: str) -> None:
    row = _approval(state, EARLIER)
    expire_restored_authority("approvals", row, REVOKED)
    # Consumption is spent evidence and an earlier expiry is never extended.
    assert row["record"] == {"state": state, "expiresAt": EARLIER}


def test_restored_allocation_lifetime_ends_but_claim_and_charge_stay() -> None:
    row: dict[str, Any] = {
        "allocation_id": str(uuid4()),
        "reservation_held": True,
        "continuation_open": True,
        "record": {"state": "claimed", "unitsCharged": 3, "expiresAt": LATER},
    }
    expected = copy.deepcopy(row)
    expected["record"]["expiresAt"] = REVOKED.isoformat()
    expire_restored_authority("request_allocations", row, REVOKED)
    assert row == expected


def test_disclosure_grant_lifetimes_end_and_missing_windows_stay_missing() -> None:
    row = {"state": "granted", "expires_at": LATER, "authority_ends_at": EARLIER}
    expire_restored_authority("disclosure_decisions", row, REVOKED)
    assert row == {
        "state": "granted",
        "expires_at": REVOKED.isoformat(),
        "authority_ends_at": EARLIER,
    }
    declined = {"state": "declined", "expires_at": None, "authority_ends_at": None}
    expire_restored_authority("disclosure_decisions", declined, REVOKED)
    assert declined == {"state": "declined", "expires_at": None, "authority_ends_at": None}


def test_old_sessions_and_coordinator_claims_are_revoked_without_stopping() -> None:
    job = {
        "session_active": True,
        "session": {"state": "active", "expiresAt": LATER},
        "job": {"state": "running"},
    }
    revoke_restored_credentials("worker_jobs", job, REVOKED)
    assert job["session_active"] is False
    assert job["session"] == {
        "state": "revoked",
        "revokedAt": REVOKED.isoformat(),
        "expiresAt": REVOKED.isoformat(),
    }
    assert job["job"] == {"state": "running"}
    coordinator = {"holder": str(uuid4()), "generation": 7, "expires_at": "infinity"}
    revoke_restored_credentials("coordinator", coordinator, REVOKED)
    assert coordinator == {"holder": None, "generation": 7, "expires_at": REVOKED.isoformat()}


def test_unaffected_families_are_returned_unchanged() -> None:
    row = {"singleton": True, "pending": 0, "running": 2, "return_reserved": 2}
    expected = copy.deepcopy(row)
    revoke_restored_credentials("work_capacity", row, REVOKED)
    expire_restored_authority("work_capacity", row, REVOKED)
    assert row == expected


def _removal(checkpoint: str, delete_by: datetime) -> WorkerCheckpointStateRemovedCapsule:
    return WorkerCheckpointStateRemovedCapsule(
        kind="worker_checkpoint_state_removed",
        intentHash="a" * 64,
        providerAgentId=str(uuid4()),
        checkpointId=checkpoint,
        jobId=str(uuid4()),
        creationRecordHash="b" * 64,
        stateSha256="c" * 64,
        originalDeleteBy=(delete_by + timedelta(days=1)).isoformat(),
        deleteBy=delete_by.isoformat(),
        removedAt=(delete_by + timedelta(seconds=5)).isoformat(),
        payloadBytesReclaimed=128,
    )


def _replay(*removals: WorkerCheckpointStateRemovedCapsule) -> CheckpointReplay:
    """Build a replay over a suffix holding only removals (no new creations)."""
    suffix = [
        SimpleNamespace(record=SimpleNamespace(phase="commit", data=removal))
        for removal in removals
    ]
    snapshot = cast(RecoverySnapshot, SimpleNamespace(suffix=suffix))
    return CheckpointReplay(snapshot, cast(StorageHolds, object()))


def test_observed_state_removal_shortens_the_projected_bound_only() -> None:
    checkpoint = str(uuid4())
    replay = _replay(_removal(checkpoint, REVOKED))
    row = {"checkpoint_id": checkpoint, "delete_by": LATER, "consumed": False}
    projected = replay.project("worker_checkpoints", row)
    assert projected == {**row, "delete_by": REVOKED.isoformat()}
    assert row["delete_by"] == LATER  # The caller's archived row is not mutated.


def test_state_removal_never_extends_an_earlier_bound() -> None:
    checkpoint = str(uuid4())
    replay = _replay(_removal(checkpoint, REVOKED))
    row = {"checkpoint_id": checkpoint, "delete_by": EARLIER}
    assert replay.project("worker_checkpoints", row) == row


def test_unremoved_checkpoints_are_unchanged() -> None:
    replay = _replay(_removal(str(uuid4()), REVOKED))
    row = {"checkpoint_id": str(uuid4()), "delete_by": LATER}
    assert replay.project("worker_checkpoints", row) == row


def test_duplicate_removal_of_one_checkpoint_conflicts() -> None:
    checkpoint = str(uuid4())
    with pytest.raises(ServiceFault) as error:
        _replay(_removal(checkpoint, REVOKED), _removal(checkpoint, REVOKED))
    assert error.value.code == "restore_projection_conflict"
