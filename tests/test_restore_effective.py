"""Check that the restore effective view only narrows restored authority."""

from __future__ import annotations

import copy
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from mycelial.services.restore_denials import _index, _project

REVOKED = datetime(2026, 11, 19, 12, 0, tzinfo=UTC)
LATER = (REVOKED + timedelta(hours=2)).isoformat()
EARLIER = (REVOKED - timedelta(hours=2)).isoformat()


def _approval(state: str, expires: str | None) -> dict[str, Any]:
    return {"approval_id": str(uuid4()), "record": {"state": state, "expiresAt": expires}}


@pytest.mark.parametrize("state", ["pending", "granted"])
def test_live_restored_approval_expires_at_local_revocation(state: str) -> None:
    row = _approval(state, LATER)
    _project("approvals", row, REVOKED, _index([]))
    assert row["record"] == {"state": "expired", "expiresAt": REVOKED.isoformat()}


@pytest.mark.parametrize("state", ["consumed", "revoked", "expired"])
def test_spent_or_ended_approval_keeps_its_state(state: str) -> None:
    row = _approval(state, EARLIER)
    _project("approvals", row, REVOKED, _index([]))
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
    _project("request_allocations", row, REVOKED, _index([]))
    assert row == expected


def test_disclosure_grant_lifetimes_end_at_local_revocation() -> None:
    row = {"state": "granted", "expires_at": LATER, "authority_ends_at": EARLIER}
    _project("disclosure_decisions", row, REVOKED, _index([]))
    assert row == {
        "state": "granted",
        "expires_at": REVOKED.isoformat(),
        "authority_ends_at": EARLIER,
    }


def test_current_deletion_evidence_shortens_content_and_checkpoint_bounds() -> None:
    content, checkpoint, other = str(uuid4()), str(uuid4()), str(uuid4())
    obligation = (REVOKED - timedelta(hours=1)).isoformat()
    removal = (REVOKED - timedelta(hours=3)).isoformat()
    evidence = [
        {"kind": "content_expiry_obligated", "contentId": content, "effectiveDeleteBy": obligation},
        {
            "kind": "worker_checkpoint_state_removed",
            "checkpointId": checkpoint,
            "deleteBy": removal,
        },
    ]
    rows = {
        "content": {"content_id": content, "delete_by": LATER},
        "checkpoint": {"checkpoint_id": checkpoint, "delete_by": LATER},
        "other": {"content_id": other, "delete_by": LATER},
    }
    _project("retained_contents", rows["content"], REVOKED, _index(evidence))
    _project("worker_checkpoints", rows["checkpoint"], REVOKED, _index(evidence))
    _project("retained_contents", rows["other"], REVOKED, _index(evidence))
    assert rows["content"]["delete_by"] == obligation
    assert rows["checkpoint"]["delete_by"] == removal
    assert rows["other"]["delete_by"] == LATER


def test_deletion_evidence_never_extends_an_earlier_archived_bound() -> None:
    content = str(uuid4())
    evidence = [{"kind": "content_local_removed", "contentId": content, "deleteBy": LATER}]
    row = {"content_id": content, "delete_by": EARLIER}
    _project("retained_contents", row, REVOKED, _index(evidence))
    assert row["delete_by"] == EARLIER


def test_identity_revocation_disables_only_matching_restored_principals() -> None:
    evidence = [
        {
            "kind": "identity_revoked",
            "issuer": "https://issuer.test",
            "referenceKind": "client",
            "reference": "compromised-client",
        }
    ]
    rows = [
        {"issuer": "https://issuer.test", "client_id": "compromised-client", "enabled": True},
        {"issuer": "https://issuer.test", "client_id": "other-client", "enabled": True},
        {"issuer": "https://other.test", "client_id": "compromised-client", "enabled": True},
    ]
    for row in rows:
        _project("principals", row, REVOKED, _index(evidence))
    assert [row["enabled"] for row in rows] == [False, True, True]


def test_issuer_revocation_disables_every_principal_of_that_issuer() -> None:
    evidence = [
        {
            "kind": "identity_revoked",
            "issuer": "https://issuer.test",
            "referenceKind": "issuer",
            "reference": "https://issuer.test",
        }
    ]
    row = {"issuer": "https://issuer.test", "client_id": "any", "enabled": True}
    _project("principals", row, REVOKED, _index(evidence))
    assert row["enabled"] is False


def test_membership_approval_never_widens_an_archived_suspension() -> None:
    agent = str(uuid4())
    evidence = [
        {
            "kind": "membership_changed",
            "agentId": agent,
            "afterRevision": 4,
            "afterState": "approved",
        }
    ]
    row = {"agent_id": agent, "state": "suspended", "revision": 3, "record": {}}
    _project("memberships", row, REVOKED, _index(evidence))
    assert (row["state"], row["revision"]) == ("suspended", 3)


def test_missing_disclosure_window_is_not_invented() -> None:
    row = {"state": "declined", "expires_at": None, "authority_ends_at": None}
    _project("disclosure_decisions", row, REVOKED, _index([]))
    assert row == {"state": "declined", "expires_at": None, "authority_ends_at": None}


def test_newer_membership_change_applies_and_older_is_ignored() -> None:
    agent = str(uuid4())
    evidence = [
        {
            "kind": "membership_changed",
            "agentId": agent,
            "afterRevision": 2,
            "afterState": "approved",
        },
        {
            "kind": "membership_changed",
            "agentId": agent,
            "afterRevision": 4,
            "afterState": "removed",
        },
        {
            "kind": "membership_changed",
            "agentId": agent,
            "afterRevision": 3,
            "afterState": "suspended",
        },
    ]
    row = {
        "agent_id": agent,
        "state": "approved",
        "revision": 3,
        "record": {"state": "approved", "revision": 3},
    }
    _project("memberships", row, REVOKED, _index(evidence))
    assert (row["state"], row["revision"]) == ("removed", 4)
    assert row["record"] == {"state": "removed", "revision": 4}
    stale = {"agent_id": agent, "state": "removed", "revision": 5, "record": {}}
    _project("memberships", stale, REVOKED, _index(evidence))
    assert (stale["state"], stale["revision"]) == ("removed", 5)


def test_old_sessions_and_coordinator_claims_are_revoked() -> None:
    job = {
        "session_active": True,
        "session": {"state": "active", "expiresAt": LATER},
        "job": {"state": "running"},
    }
    _project("worker_jobs", job, REVOKED, _index([]))
    assert job["session_active"] is False
    assert job["session"] == {
        "state": "revoked",
        "revokedAt": REVOKED.isoformat(),
        "expiresAt": REVOKED.isoformat(),
    }
    # Revocation is not stopping evidence: the job lifecycle is unchanged.
    assert job["job"] == {"state": "running"}
    coordinator = {"holder": str(uuid4()), "generation": 7, "expires_at": "infinity"}
    _project("coordinator", coordinator, REVOKED, _index([]))
    assert coordinator == {"holder": None, "generation": 7, "expires_at": REVOKED.isoformat()}


def test_unaffected_families_are_returned_unchanged() -> None:
    row = {"singleton": True, "pending": 0, "running": 2, "return_reserved": 2}
    expected = copy.deepcopy(row)
    _project("work_capacity", row, REVOKED, _index([]))
    assert row == expected
