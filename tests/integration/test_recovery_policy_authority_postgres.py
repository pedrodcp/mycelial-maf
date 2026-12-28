"""Check installed approval authority during policy activation capture failures."""

from __future__ import annotations

import hashlib
import json
import os
import platform
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference, parse_policy_toml
from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused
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


def test_reclaim_keeps_the_current_policy_and_each_revocation() -> None:
    """Old activations go; the current one, each revocation and each retry stay (ticket 62)."""
    with _harness(
        "policy_authority_reclaim", captured_policy=False, capture_policy_authority=True
    ) as h:
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=h.settings.owner_id, agentId=h.settings.instance_id)
        policy["name"] = "reclaim-policy"
        registration = {"commandId": str(uuid4()), "kind": "policy", "body": policy}
        registered = h.call({"operation": "register_configuration", "registration": registration})
        assert registered["state"] == "recorded"
        requests: list[dict[str, Any]] = []
        answers: list[dict[str, Any]] = []
        steps = ("activate", "activate", "revoke", "activate", "activate")
        for revision, command in enumerate(steps, start=1):
            requests.append(
                {
                    "operation": "activate_definition",
                    "command": {
                        "commandId": str(uuid4()),
                        "expectedRevision": revision,
                        "kind": "policy",
                        "definitionRef": definition_reference(policy),
                        "command": command,
                    },
                }
            )
            answers.append(h.call(requests[-1]))
            assert answers[-1].get("revision") == revision + 1, answers[-1]
        before = _relays(h)
        assert [row.state for row in before] == [
            "active",
            "active",
            "revoked",
            "active",
            "active",
        ]
        _check_database_rules(h, before)
        assert h.call({"operation": "reclaim_authority"}) == {"reclaimed": True}
        kept = _relays(h)
        assert kept == [before[2], before[4]]
        current = h.call({"operation": "current_policy"})
        assert current["activationId"] == answers[-1]["activationId"]
        # Each exact retry gets its first answer, also when its relay is gone.
        for request, answer in zip(requests, answers, strict=True):
            assert h.call(request) == answer
        assert _relays(h) == kept
        following = {
            "operation": "activate_definition",
            "command": requests[0]["command"]
            | {"commandId": str(uuid4()), "expectedRevision": 6, "command": "revoke"},
        }
        assert h.call(following).get("state") == "revoked"
        assert h.call({"operation": "reclaim_authority"}) == {"reclaimed": True}
        assert [row.state for row in _relays(h)] == ["revoked", "revoked"]


def _relays(h: _Harness) -> list[Any]:
    with h.operator.begin() as connection:
        return list(
            connection.execute(
                text("""
                    SELECT change_id,sequence,capsule#>>'{after,state}' AS state,
                        terminal_receipt->>'recordHash' AS digest
                    FROM control.recovery_authority_outbox ORDER BY topic,sequence
                """)
            ).all()
        )


def _check_database_rules(h: _Harness, relays: list[Any]) -> None:
    """The delete step checks each rule itself; without a spoiled row it accepts."""
    relay = "UPDATE control.recovery_authority_outbox SET "
    observed = relay + "topic='membership_observations'"
    owner = """
        ;INSERT INTO control.membership_observations
            (agent_id,revision,state,blocked,reason_code,logical_bytes,
             recovery_sequence,recovery_gap)
        SELECT subject,1,'approved',false,'authority_unavailable',1,99,%s
        FROM control.recovery_authority_outbox LIMIT 1
    """
    spoils = {
        "none": ("SELECT 1", True),
        "owner-gap": (
            """
            UPDATE control.activation_slots SET recovery_gap=true,
                recovery_gap_change_id=gen_random_uuid(),
                recovery_gap_body_sha256=repeat('a',64)
            """,
            False,
        ),
        "owner-behind": ("UPDATE control.activation_slots SET recovery_sequence=1", False),
        "later-unpublished": (relay + "terminal_receipt=NULL WHERE sequence>2", False),
        "earlier-unpublished": (relay + "terminal_receipt=NULL WHERE sequence=1", False),
        "blocked": (relay + "capsule=jsonb_set(capsule,'{after,blocked}','true')", False),
        "no-state": (relay + "capsule=capsule #- '{after,state}'", False),
        "no-observation": (observed, False),
        "observation": (observed + owner % "false", True),
        "observation-gap": (observed + owner % "true", False),
    }
    tables = ("recovery_authority_outbox", "activation_slots", "membership_observations")
    with h.operator.begin() as connection:
        for name, (spoil, allowed) in spoils.items():
            for row in (relays[1], relays[2], relays[4]):
                outer = connection.begin_nested()
                for table in tables:
                    connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
                for statement in spoil.split(";"):
                    connection.exec_driver_sql(statement)
                for table in tables:
                    connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")
                batch = {
                    "kind": "authority",
                    "keys": [UUID(str(row.change_id))],
                    "hashes": [row.digest],
                    "operation": uuid4(),
                }
                connection.execute(SAVE, batch)
                if allowed and row == relays[1]:
                    released = connection.execute(RECLAIM, batch).all()
                    assert [value[1] for value in released] == [16384], name
                else:
                    _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
                outer.rollback()
