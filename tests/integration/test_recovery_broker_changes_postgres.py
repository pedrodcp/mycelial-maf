"""Verify signed effect evidence through the installed broker and recovery adapter."""

from __future__ import annotations

import hashlib
import os
import platform
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference
from tests.integration.test_broker_postgres import Environment
from tests.integration.test_broker_postgres import authority_environment as _authority_environment
from tests.integration.test_broker_postgres import environment as _broker_environment
from tests.integration.test_recovery_action_postgres import _action_request
from tools.recovery_accounting_fixture import source_network_profile
from tools.recovery_action_fixture import (
    action_actor,
    action_as_producer,
    action_gate,
    source_action_transport,
    wait_action_gate,
)
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page

authority_environment = _authority_environment
broker_environment = _broker_environment

pytestmark = [
    pytest.mark.acceptance("A53", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_BROKER_CHANGES_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed action and recovery adapters, TLS PG and separate custody",
    ),
]


@dataclass(frozen=True)
class _ActionCase:
    env: Environment
    journal: RecoveryJournalFixture
    source: str
    network: str
    transport: str
    request: dict[str, Any]

    def invoke(self, command: dict[str, Any]) -> dict[str, Any]:
        return action_as_producer(
            self.journal, self.source, self.network, self.transport, self.request | command
        )

    def terminals(self, operation: str) -> list[dict[str, Any]]:
        return [
            entry["record"]["data"]
            for entry in read_record_page(self.journal, after_sequence=0, limit=64)["records"]
            if entry["record"]["phase"] == "commit"
            and entry["record"]["data"].get("plan", {}).get("operation") == operation
        ]


@pytest.fixture()
def broker_capture(broker_environment: Environment) -> Iterator[_ActionCase]:
    env, base = broker_environment, broker_environment.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(env)
        request.update(captureActionChanges=True, omitProfile=True)
        with (
            source_profile(journal, base.agent_settings) as source,
            source_network_profile(
                journal,
                base.gate.session,
                network_origin=base.gate.network.origin,
                issuer=base.gate.issuer,
                principal=base.gate.principal,
                ca_file=Path(base.agent_settings.database.ca_file),
            ) as network,
            source_action_transport(
                journal, env.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
        ):
            yield _ActionCase(env, journal, source, network, transport, request)
    finally:
        journal.close()


@pytest.mark.parametrize("authority_environment", ["action-effect-reconcile"], indirect=True)
def test_effect_reconciliation_blocks_continuation_until_exact_publication(
    broker_capture: _ActionCase,
) -> None:
    """Recover the original observation without a worker session or another send."""
    case = broker_capture
    agent_id = case.env.authority.agent_settings.instance_id
    before = list(case.env.destination.effects)
    interrupted_response = case.invoke(
        {"interruptBeforeTerminal": True, "terminalKind": "action_observed"}
    )
    assert interrupted_response["interruptedBeforeTerminal"] is True
    assert case.env.destination.effects == [*before, {"amount": 1}]
    action = interrupted_response["actionId"]
    task = case.env.job["context"]["taskRef"]["taskId"]
    ledger = {"operation": "actionLedger", "taskId": task}
    assert case.invoke(ledger)["error"] == "journal_capture_pending"
    with case.env.authority.operator.begin() as connection:
        transport_receipt = connection.execute(
            text("SELECT receipt FROM control.broker_actions WHERE action_id=:id"),
            {"id": UUID(action)},
        ).scalar_one()
        connection.execute(
            text("DELETE FROM payload.compatibility_broker_jobs WHERE session_sha256=:id"),
            {"id": hashlib.sha256(case.env.session.encode()).hexdigest()},
        )
    assert transport_receipt["effectState"] == "unknown"
    assert case.invoke({})["error"] == "unauthenticated"

    # The installed adapter observes the independent effect ledger. The source
    # must preserve the original HTTP response as a separate unknown effect.
    observed = {
        "actionId": action,
        "agentId": agent_id,
        "receiptId": str(uuid4()),
        "observedAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "outcome": "succeeded",
        "effectState": "confirmed_applied",
        "evidenceRefs": [{"ownerAgentId": agent_id, "artifactId": str(uuid4())}],
    }
    command = {
        "operation": "reconcileEffect",
        "actionId": action,
        "parametersSha256": hashlib.sha256(rfc8785.dumps({"amount": 1})).hexdigest(),
        "receipt": observed,
    }
    wrong_binding = case.invoke(command | {"parametersSha256": "0" * 64})
    assert wrong_binding["error"] == "reconciliation_binding_changed"
    assert case.invoke(ledger)["error"] == "journal_capture_pending"
    interrupted = case.invoke(command | {"interruptActionChange": "effect_reconciled"})
    assert interrupted == {"interruptedActionChange": "effect_reconciled", "actionId": action}
    assert case.invoke(ledger)["error"] == "journal_capture_pending"
    assert case.env.destination.effects == [*before, {"amount": 1}]

    assert case.invoke(command) == {"reconciled": True}
    assert case.invoke(command) == {"reconciled": True}
    assert case.invoke(ledger)["receiptRefs"] == [
        {"ownerAgentId": agent_id, "artifactId": observed["receiptId"]}
    ]
    decisions = case.terminals("effect_reconciled")
    assert len(decisions) == 1
    serialized = rfc8785.dumps(decisions)
    assert observed["receiptId"].encode() in serialized
    assert observed["evidenceRefs"][0]["artifactId"].encode() not in serialized
    assert b'"amount"' not in serialized and b"synthetic-secret" not in serialized
    with case.env.authority.operator.begin() as connection:
        assert (
            connection.execute(
                text("SELECT receipt FROM control.broker_actions WHERE action_id=:id"),
                {"id": UUID(action)},
            ).scalar_one()
            == transport_receipt
        )
    assert case.env.destination.effects == [*before, {"amount": 1}]


@pytest.mark.parametrize("authority_environment", ["broker-proposal-pending"], indirect=True)
def test_pending_proposal_blocks_https_then_resumes_the_original_action(
    broker_capture: _ActionCase,
) -> None:
    """A matching unclaimed proposal may proceed only after its exact terminal exists."""
    case = broker_capture
    before = list(case.env.destination.effects)
    interrupted = case.invoke({"interruptActionChange": "broker_proposed"})
    assert interrupted["interruptedActionChange"] == "broker_proposed"
    assert case.env.destination.effects == before
    case.journal.stop_custodian()
    try:
        assert case.invoke({})["error"].startswith("journal_")
        assert case.env.destination.effects == before
    finally:
        case.journal.start_custodian()
    result = case.invoke({})
    assert result["actionId"] == interrupted["actionId"]
    assert result["receipt"]["effectState"] == "unknown"
    assert case.env.destination.effects == [*before, {"amount": 1}]
    assert len(case.terminals("broker_proposed")) == 1
    assert case.invoke({}) == result
    assert case.env.destination.effects == [*before, {"amount": 1}]


@pytest.mark.parametrize("authority_environment", ["broker-legacy-receipt"], indirect=True)
def test_existing_legacy_receipt_keeps_its_clock_and_spent_claim(
    broker_capture: _ActionCase,
) -> None:
    """Capture the original legacy observation without generating new effect authority."""
    case = broker_capture
    before = list(case.env.destination.effects)
    original = case.invoke({"captureActionChanges": False})
    assert original["receipt"]["effectState"] == "unknown"
    assert case.env.destination.effects == [*before, {"amount": 1}]
    assert case.invoke({}) == original
    assert case.invoke({}) == original
    observations = case.terminals("outcome_legacy")
    assert len(observations) == 1
    plan = observations[0]["plan"]
    assert plan["subjectId"] == original["actionId"]
    assert plan["occurredAt"] == original["receipt"]["observedAt"]
    assert plan["observation"]["claimId"] != original["actionId"]
    assert plan["observation"]["effectState"] == "unknown"
    assert case.env.destination.effects == [*before, {"amount": 1}]


@pytest.mark.parametrize(
    "authority_environment,step",
    [("broker-unclaimed-denial", "intent"), ("broker-prepare-denial", "proposal-terminal")],
    indirect=["authority_environment"],
    scope="module",
)
def test_policy_denial_before_claim_sql_records_a_local_no_send(
    broker_capture: _ActionCase, tmp_path: Path, step: str
) -> None:
    """Retain a definite local denial while the original claim remains unowned."""
    case = broker_capture
    env = case.env
    before = list(env.destination.effects)
    with (
        action_gate(case.journal, tmp_path / "action-events") as gate,
        action_actor(
            case.journal,
            case.source,
            case.network,
            case.transport,
            case.request
            | {
                "gate": "old",
                "gateIntent": step == "intent",
                "gateProposalTerminal": step == "proposal-terminal",
                "gateMembership": False,
            },
            gate_directory=gate,
        ) as actor,
    ):
        wait_action_gate(gate, "old-ready", actor)
        (gate / "old-start").touch()
        wait_action_gate(gate, f"old-{step}", actor)
        with env.authority.authority.store.pools.ordinary.begin() as connection:
            current, replacement = env.policy.current(connection, "policy")
        replacement["name"] = f"deny-{uuid4().hex}"
        replacement["rules"][0]["effect"] = "deny"
        policy_ref = definition_reference(replacement)
        identity = AuthenticatedIdentity(
            UUID(int=301), UUID(env.authority.agent_settings.instance_id), "harness", "fresh"
        )
        env.policy.register(
            identity,
            rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": replacement}),
        )
        env.policy.change(
            identity,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "kind": "policy",
                    "command": "activate",
                    "expectedRevision": current["revision"],
                    "definitionRef": policy_ref,
                }
            ),
        )
        (gate / f"old-{step}-release").touch()
        assert actor.result()["error"] == "policy_denied"
    assert env.destination.effects == before

    retained = case.invoke({})
    assert retained["receipt"]["effectState"] == "confirmed_not_applied"
    outcomes = case.terminals("outcome_unclaimed")
    assert len(outcomes) == 1
    plan = outcomes[0]["plan"]
    assert plan["subjectId"] == retained["actionId"]
    proposals = case.terminals("broker_proposed")
    assert len(proposals) == 1 and proposals[0]["plan"]["subjectId"] == retained["actionId"]
    assert plan["observation"]["claimId"] is None
    assert plan["observation"]["responseStatus"] is None
    assert not case.terminals("effect_reconciled")
    assert env.destination.effects == before
