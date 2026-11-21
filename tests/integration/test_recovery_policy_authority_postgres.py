"""Check installed approval authority during policy activation capture failures."""

from __future__ import annotations

import hashlib
import json
import os
import platform
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
import rfc8785

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference, parse_policy_toml
from tests.integration.test_recovery_consent_postgres import _harness
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_AUTHORITY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed policy and approval SDK, PostgreSQL, and independent custody",
    ),
]


def test_limits_publication_fences_existing_approval_and_outage_preserves_revocation() -> None:
    with _harness("policy_authority", captured_policy=False, capture_policy_authority=True) as h:
        agent = h.settings.instance_id
        assert h.journal.sdk(
            "reserve",
            request={
                "transactionId": str(uuid4()),
                "bindingSha256": "d" * 64,
                "scopes": ["revocation"],
                "entities": [{"family": "identity_revocations", "id": agent}],
            },
        ) == {"error": "journal_forbidden"}
        body = reference_limits()
        body.update(name=f"private-limits-{uuid4().hex}", approvalSeconds=55)
        registration = {"commandId": str(uuid4()), "kind": "limits", "body": body}
        assert (
            h.call({"operation": "register_configuration", "registration": registration})["state"]
            == "recorded"
        )
        approval = str(uuid4())
        binding = {
            "ownerId": h.settings.owner_id,
            "agentId": agent,
            "actionId": str(uuid4()),
            "context": {"kind": "goal", "goalRef": {"agentId": agent, "goalId": str(uuid4())}},
            "recipientRef": "https-operation:" + "a" * 64,
            "operationKind": "share.input",
            "parametersSha256": "b" * 64,
            "dataSha256": "c" * 64,
            "authorityEndsAt": (datetime.now(UTC) + timedelta(minutes=5))
            .isoformat()
            .replace("+00:00", "Z"),
        }
        grant = h.call({"operation": "grant_approval", "approvalId": approval, "binding": binding})
        assert grant.get("state") == "granted", grant
        ready = {"operation": "approval_ready", "approvalId": approval, "binding": grant["binding"]}
        assert h.call(ready) == {"ready": True}

        reference = definition_reference(body)
        command = {
            "commandId": str(uuid4()),
            "expectedRevision": 0,
            "kind": "limits",
            "definitionRef": reference,
            "command": "activate",
        }
        request = {"operation": "activate_definition", "command": command}
        assert h.call(
            request
            | {"interruptBeforeTerminal": True, "interruptKind": "policy_activation_changed"}
        ) == {"interruptedBeforeTerminal": True}
        assert h.call(ready) == {"error": "journal_capture_pending", "status": 503}
        committed = h.call(request)
        assert committed.get("state") == "active", committed
        assert h.call(request) == committed
        assert h.call(ready) == {"ready": True}
        revoke = {
            "operation": "activate_definition",
            "command": command
            | {"commandId": str(uuid4()), "command": "revoke", "expectedRevision": 1},
        }

        h.journal.pause_custodian()
        try:
            assert h.call(revoke) == {"error": "journal_capture_pending", "status": 503}
            assert h.call(ready) == {"error": "journal_capture_pending", "status": 503}
        finally:
            h.journal.resume_custodian()
        assert h.call(revoke) == {"error": "journal_capture_pending", "status": 503}
        assert h.call(
            {
                "operation": "activate_definition",
                "command": command | {"commandId": str(uuid4()), "expectedRevision": 2},
            }
        ) == {"error": "journal_capture_pending", "status": 503}

        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=h.settings.owner_id, agentId=agent, name="private-policy-replacement")
        assert (
            h.call(
                {
                    "operation": "register_configuration",
                    "registration": {"commandId": str(uuid4()), "kind": "policy", "body": policy},
                }
            )["state"]
            == "recorded"
        )
        updated = h.call(
            {
                "operation": "activate_definition",
                "command": {
                    "commandId": str(uuid4()),
                    "expectedRevision": 1,
                    "kind": "policy",
                    "definitionRef": definition_reference(policy),
                    "command": "activate",
                },
            }
        )
        assert updated.get("revision") == 2, updated
        assert h.call(ready) == {"error": "approval_unavailable", "status": 403}
        policy_revocation = {
            "operation": "activate_definition",
            "command": {
                "commandId": str(uuid4()),
                "expectedRevision": 2,
                "kind": "policy",
                "definitionRef": definition_reference(policy),
                "command": "revoke",
            },
        }
        revoked = h.call(policy_revocation)
        assert (revoked.get("state"), revoked.get("revision")) == ("revoked", 3), revoked
        assert h.call(policy_revocation) == revoked

        before_loss = h.records()
        terminals = [
            entry["record"]
            for entry in before_loss
            if entry["record"]["data"].get("kind") == "policy_activation_changed"
        ]
        assert len(terminals) == 3
        limits_terminal, policy_terminal, revocation_terminal = terminals
        assert policy_terminal["data"]["before"]["revision"] == 1
        assert policy_terminal["data"]["after"]["activationId"] == updated["activationId"]
        assert policy["name"] not in json.dumps(policy_terminal)
        assert revocation_terminal["data"]["before"] == policy_terminal["data"]["after"]
        assert revocation_terminal["data"]["after"]["state"] == "revoked"
        capsule = limits_terminal["data"]
        assert capsule["before"] is None
        assert capsule["after"]["activationId"] == committed["activationId"]
        assert capsule["after"]["definitionSha256"] == reference["sha256"]
        assert body["name"] not in json.dumps(capsule)
        decided = h.journal.sdk(
            "transaction", role="reader", transactionId=limits_terminal["transactionId"]
        )
        assert (
            decided["terminalReceipt"]["completionSha256"]
            == hashlib.sha256(rfc8785.dumps(capsule)).hexdigest()
        )
        h.operator.dispose()
        h.source.destroy_database_volume()
        recovered = read_restore_prefix(h.journal)
        assert recovered["records"] == before_loss
        assert recovered["checkpoint"]["coverageScopes"] == []
