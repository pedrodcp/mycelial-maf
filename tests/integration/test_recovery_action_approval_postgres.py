"""Exercise captured owner approval lifecycle through the installed owner facade."""

from __future__ import annotations

import hashlib
import os
import platform
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACTION_LIFECYCLE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed owner operations, TLS PostgreSQL and independent custody",
    ),
]

PRIVATE_RECIPIENT = "private-approval-recipient"


def _proposal(harness: _Harness) -> dict[str, Any]:
    agent = harness.settings.instance_id
    return {
        "operation": "propose_approval",
        "approvalId": str(uuid4()),
        "binding": {
            "ownerId": harness.settings.owner_id,
            "agentId": agent,
            "actionId": str(uuid4()),
            "context": {
                "kind": "goal",
                "goalRef": {"agentId": agent, "goalId": str(uuid4())},
            },
            "recipientRef": PRIVATE_RECIPIENT,
            "operationKind": "share.input",
            "parametersSha256": "b" * 64,
            "dataSha256": "c" * 64,
            "authorityEndsAt": (datetime.now(UTC) + timedelta(minutes=5))
            .isoformat()
            .replace("+00:00", "Z"),
        },
    }


def _command(
    request: dict[str, Any], operation: str, revision: int, *, expires: datetime | None = None
) -> dict[str, Any]:
    command = {
        "commandId": str(uuid4()),
        "approvalId": request["approvalId"],
        "expectedRevision": revision,
        "command": operation,
    }
    if expires is not None:
        command["expiresAt"] = expires.isoformat().replace("+00:00", "Z")
    return {"operation": "change_approval", "approvalId": request["approvalId"], "command": command}


def _read(harness: _Harness, proposal: dict[str, Any]) -> dict[str, Any]:
    return harness.call({"operation": "read_approval", "approvalId": proposal["approvalId"]})


def _terminals(harness: _Harness) -> list[dict[str, Any]]:
    return [
        record["data"]
        for item in harness.records()
        if (record := item["record"])["phase"] == "commit"
        and record["data"].get("kind") == "action_changed"
        and record["data"]["plan"]["family"] == "approvals"
    ]


def test_owner_approval_retries_and_outage_revocation() -> None:
    with _harness("action_approval_retries", captured_policy=False, capture_action=True) as harness:
        proposed = _proposal(harness)
        assert harness.call(proposed | {"interruptAfterActionIntent": "approval_proposed"}) == {
            "interruptedAfterActionIntent": True
        }
        assert _read(harness, proposed) == {"error": "not_found", "status": 404}
        first = [
            item["record"]
            for item in harness.records()
            if item["record"]["phase"] == "intent" and item["record"]["scopes"] == ["action"]
        ]
        assert len(first) == 1
        assert harness.call(proposed)["approvalId"] == proposed["approvalId"]
        pending = _read(harness, proposed)
        assert (pending["state"], pending["revision"]) == ("pending", 1)

        grant = _command(proposed, "grant", 1)
        ready = {
            "operation": "approval_ready",
            "approvalId": proposed["approvalId"],
            "binding": pending["binding"],
        }
        assert harness.call(grant | {"interruptAfterActionIntent": "approval_granted"}) == {
            "interruptedAfterActionIntent": True
        }
        assert harness.call(ready) == {"ready": False}
        assert harness.call(
            grant | {"interruptBeforeTerminal": True, "interruptKind": "action_changed"}
        ) == {"interruptedBeforeTerminal": True}
        assert harness.call(ready) == {"error": "journal_capture_pending", "status": 503}
        granted = harness.call(grant)
        assert granted.get("state") == "granted", granted
        assert harness.call(grant) == granted
        assert harness.call(_command(proposed, "grant", 1)) == {"error": "conflict", "status": 409}
        assert harness.call(ready) == {"ready": True}

        terms = _terminals(harness)
        assert [term["plan"]["operation"] for term in terms] == [
            "approval_proposed",
            "approval_granted",
        ]
        assert terms[0]["intentHash"] == first[0]["recordHash"]
        assert terms[0]["plan"]["occurredAt"] == pending["createdAt"]
        assert terms[1]["plan"]["occurredAt"] == granted["grantedAt"]
        assert (
            terms[1]["plan"]["beforeSha256"] == hashlib.sha256(rfc8785.dumps(pending)).hexdigest()
        )
        assert terms[1]["afterSha256"] == hashlib.sha256(rfc8785.dumps(granted)).hexdigest()
        assert PRIVATE_RECIPIENT.encode() not in rfc8785.dumps(harness.records())

        revoke = _command(proposed, "revoke", granted["revision"])
        harness.journal.pause_custodian()
        try:
            assert harness.call(revoke) == {"error": "journal_capture_pending", "status": 503}
            assert harness.call(ready) == {"error": "approval_unavailable", "status": 403}
        finally:
            harness.journal.resume_custodian()

        with harness.operator.begin() as connection:
            saved = connection.execute(
                text("SELECT record FROM control.approvals WHERE approval_id=:approval"),
                {"approval": UUID(proposed["approvalId"])},
            ).scalar_one()
        assert (saved["state"], saved["revision"], saved["reasonCode"]) == (
            "revoked",
            3,
            "owner_revoked",
        )
        assert saved["expiresAt"] == granted["expiresAt"]
        assert harness.call(revoke) == {"error": "journal_capture_pending", "status": 503}
        assert harness.call(grant) == {"error": "journal_capture_pending", "status": 503}
        assert _terminals(harness) == terms


def test_lazy_expiry_retains_original_grant_after_source_loss() -> None:
    with _harness("action_approval_expiry", captured_policy=False, capture_action=True) as harness:
        proposal = _proposal(harness)
        assert harness.call(proposal)["approvalId"] == proposal["approvalId"]
        expiry = datetime.now(UTC) + timedelta(seconds=12)
        granted = harness.call(_command(proposal, "grant", 1, expires=expiry))
        assert granted.get("state") == "granted", granted
        time.sleep(max(0, (expiry - datetime.now(UTC)).total_seconds()) + 0.05)
        expired = _read(harness, proposal)
        assert (expired["state"], expired["revision"], expired["reasonCode"]) == (
            "expired",
            3,
            "authority_expired",
        )
        assert expired["expiresAt"] == granted["expiresAt"]
        assert harness.call(
            {
                "operation": "approval_ready",
                "approvalId": proposal["approvalId"],
                "binding": granted["binding"],
            }
        ) == {"error": "approval_unavailable", "status": 403}
        terms = _terminals(harness)
        assert [term["plan"]["operation"] for term in terms] == [
            "approval_proposed",
            "approval_granted",
            "approval_expired",
        ]
        assert (
            terms[-1]["plan"]["beforeSha256"] == hashlib.sha256(rfc8785.dumps(granted)).hexdigest()
        )
        assert terms[-1]["afterSha256"] == hashlib.sha256(rfc8785.dumps(expired)).hexdigest()
        prefix = read_restore_prefix(harness.journal)
        harness.operator.dispose()
        harness.source.destroy_database_volume()
        assert read_restore_prefix(harness.journal) == prefix
        assert prefix["checkpoint"]["coverageScopes"] == []
        assert PRIVATE_RECIPIENT.encode() not in rfc8785.dumps(prefix)
