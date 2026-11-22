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
from sqlalchemy.exc import SQLAlchemyError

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
            item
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
        assert harness.call(grant) == granted
        assert harness.call(ready) == {"error": "approval_unavailable", "status": 403}
        assert _terminals(harness) == terms


def test_lazy_expiry_retains_original_grant_after_source_loss() -> None:
    with _harness("action_approval_expiry", captured_policy=False, capture_action=True) as harness:
        first, second = _proposal(harness), _proposal(harness)
        for proposal in (first, second):
            assert harness.call(proposal)["approvalId"] == proposal["approvalId"]
        expiry = datetime.now(UTC) + timedelta(seconds=12)
        grants = [
            harness.call(_command(proposal, "grant", 1, expires=expiry))
            for proposal in (first, second)
        ]
        assert all(grant.get("state") == "granted" for grant in grants), grants
        with (
            pytest.raises(SQLAlchemyError, match="action_source_relay_required"),
            harness.operator.begin() as connection,
        ):
            connection.execute(
                text("""
                    UPDATE control.approvals SET record=jsonb_set(record,'{revision}','3'::jsonb)
                    WHERE approval_id=:approval
                """),
                {"approval": UUID(first["approvalId"])},
            )
        time.sleep(max(0, (expiry - datetime.now(UTC)).total_seconds()) + 0.05)

        fault = {"interruptBeforeTerminal": True, "interruptKind": "action_changed"}
        ready = {
            "operation": "approval_ready",
            "approvalId": first["approvalId"],
            "binding": grants[0]["binding"],
        }
        # The claim transaction denies and rolls back. Only the local expiry
        # commits in a separate safety transaction. Exit before its terminal.
        assert harness.call(ready | fault) == {"interruptedBeforeTerminal": True}
        assert harness.call(ready) == {"error": "approval_unavailable", "status": 403}
        expired = _read(harness, first)
        assert (expired["state"], expired["revision"], expired["reasonCode"]) == (
            "expired",
            3,
            "authority_expired",
        )
        assert expired["expiresAt"] == grants[0]["expiresAt"]

        # The owning retry must commit local expiry before custody fails.
        # Recover that exact marker through the authorized owner page.
        assert harness.call(
            {"operation": "publish_approval", "approvalId": second["approvalId"]} | fault
        ) == {"interruptedBeforeTerminal": True}
        page = harness.call({"operation": "list_approvals"})
        saved = {record["approvalId"]: record for record in page["items"]}
        assert saved[first["approvalId"]] == expired
        assert saved[second["approvalId"]]["state"] == "expired"
        assert saved[second["approvalId"]]["expiresAt"] == grants[1]["expiresAt"]
        assert _read(harness, second) == saved[second["approvalId"]]

        terms = _terminals(harness)
        assert [term["plan"]["operation"] for term in terms] == [
            "approval_proposed",
            "approval_proposed",
            "approval_granted",
            "approval_granted",
            "approval_expired",
            "approval_expired",
        ]
        for grant, terminal in zip(grants, terms[-2:], strict=True):
            assert terminal["plan"]["subjectId"] == grant["approvalId"]
            assert (
                terminal["plan"]["beforeSha256"] == hashlib.sha256(rfc8785.dumps(grant)).hexdigest()
            )
            after = saved[grant["approvalId"]]
            assert terminal["afterSha256"] == hashlib.sha256(rfc8785.dumps(after)).hexdigest()
        prefix = read_restore_prefix(harness.journal)
        assert prefix.get("records") == harness.records(), prefix
        assert prefix["checkpoint"]["coverageScopes"] == []
        harness.operator.dispose()
        harness.source.destroy_database_volume()
        recovered = read_restore_prefix(harness.journal)
        assert recovered.get("records") == prefix["records"], recovered.keys()
        for field in ("headSequence", "headHash", "completeThrough", "coverageScopes"):
            assert recovered["checkpoint"][field] == prefix["checkpoint"][field]
        assert PRIVATE_RECIPIENT.encode() not in rfc8785.dumps(recovered)
