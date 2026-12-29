"""Capture an exact owner-approved action without treating the grant as execution.

The existing compatibility seam supplies only the installed job context. Owner
grant, source claim/consumption, membership, independent custody and destination
HTTPS use real authenticated services and protected source-owned credentials.
Owner tokens and custodian signing keys never enter the source producer.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from joserfc.jwk import ECKey, RSAKey
from sqlalchemy import text

from mycelial.identity import ServiceTokenClient
from mycelial.services.approval_client import ApprovalClient
from tests.integration.test_approvals_postgres import Environment
from tests.integration.test_approvals_postgres import (
    authority_environment as _authority_environment,
)
from tests.integration.test_approvals_postgres import broker_environment as _broker_environment
from tests.integration.test_approvals_postgres import environment as _approval_environment
from tests.integration.test_broker_postgres import activate_policy
from tests.integration.test_recovery_action_postgres import _action_request
from tools.recovery_accounting_fixture import source_network_profile
from tools.recovery_action_fixture import (
    action_actor,
    action_as_producer,
    action_gate,
    action_records,
    inspect_as_producer,
    source_action_transport,
    wait_action_gate,
)
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.service_fixture import start_service

authority_environment = _authority_environment
broker_environment = _broker_environment
approval_environment = _approval_environment

pytestmark = [
    pytest.mark.acceptance("A08", "A18", "A53", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_APPROVED_ACTION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real owner grant, broker/membership HTTPS, TLS PG and independent custody",
    ),
]


def _separate_owner_api(e: Environment) -> tuple[ApprovalClient, ServiceTokenClient]:
    """Register a distinct owner assertion key without copying it into the source."""
    base = e.broker.authority
    # The older compatibility fixture shares an RSA assertion key across
    # clients. Give owner automation its own registered key before obtaining
    # any grant token; that private key never enters the source producer.
    owner_key = RSAKey.generate_key(2048, parameters={"kid": "recovery-owner-approval"})
    assert owner_key.thumbprint() != base.gate.session.assertion_key.thumbprint()
    owner_client = base.fixture.operator_request("GET", "/clients?clientId=owner-automation")[0]
    owner_client["attributes"]["jwks.string"] = json.dumps(
        {"keys": [owner_key.as_dict(alg="RS256", use="sig")]}
    )
    base.fixture.operator_request("PUT", f"/clients/{owner_client['id']}", owner_client)
    owner_tokens = ServiceTokenClient(
        "owner-automation",
        f"{base.fixture.issuer}/protocol/openid-connect/token",
        owner_key,
        ECKey.generate_key("P-256"),
        tls=base.fixture.tls,
    )
    owner_api = ApprovalClient(
        base.agent_settings.control_origin,
        UUID(base.agent_settings.instance_id),
        owner_tokens,
        tls=base.fixture.tls,
    )
    return owner_api, owner_tokens


def _wait_for_coordinator_fence(base: Any) -> None:
    """Wait until the captured service has published its own coordinator generation.

    The stopped service keeps its lease for up to 10 seconds. Only then can the new
    one take it, which adds two journal records and one storage charge. A test that
    compares records or storage must start after that.
    """
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        with base.operator.begin() as connection:
            if connection.execute(
                text("""
                    SELECT EXISTS(SELECT FROM control.recovery_journal_outbox o
                        JOIN control.coordinator c ON c.generation=o.after_generation
                        WHERE o.terminal_receipt IS NOT NULL
                            AND c.expires_at>clock_timestamp())
                """)
            ).scalar_one():
                return
        time.sleep(0.2)
    raise AssertionError("the captured service did not take the coordinator lease")


@contextmanager
def _captured_owner_service(base: Any, journal: RecoveryJournalFixture) -> Iterator[None]:
    """Serve the same public owner endpoint from an independently captured service.

    A grant has its own first retention bound after the broker is enrolled, so a
    service without a custody profile refuses it.
    """
    original = base.service_container
    base.fixture.docker("stop", "--time", "1", original)
    captured = base.service_container = start_service(
        base.fixture,
        base.agent_settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
    )
    try:
        _wait_for_coordinator_fence(base)
        yield
    finally:
        base.fixture.docker("rm", "--force", "--volumes", captured)
        base.fixture.containers.remove(captured)
        base.service_container = original


@pytest.mark.parametrize("authority_environment", ["legacy-owner-grant"], indirect=True)
def test_owner_grant_consumption_and_claim_have_custody_before_effect(
    approval_environment: Environment,
) -> None:
    """Publish one exact consumed approval with its claim before applying the effect."""
    b = approval_environment.broker
    base = b.authority
    journal = RecoveryJournalFixture.start(
        authority_id=base.agent_settings.instance_id, total_bytes=64 * 1048576
    )
    observed: list[dict[str, Any]] = []
    owner_tokens = owner_api = None
    try:
        owner_api, owner_tokens = _separate_owner_api(approval_environment)
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            # The broker body has an independently captured first retention bound.
            # Ticket 48: the journal-profile service also captures its inbox and
            # outbox as ``delivery`` records with ``accounting`` queue facts.
            producer["scopes"] = ["accounting", "action", "deletion", "delivery", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        activate_policy(b, "require_approval")
        request, ca_pem = _action_request(b)
        with (
            _captured_owner_service(base, journal),
            source_profile(journal, base.agent_settings) as source_volume,
            source_network_profile(
                journal,
                base.gate.session,
                network_origin=base.gate.network.origin,
                issuer=base.gate.issuer,
                principal=base.gate.principal,
                ca_file=Path(base.agent_settings.database.ca_file),
            ) as network_volume,
            source_action_transport(
                journal, b.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
        ):
            proposed = action_as_producer(
                journal, source_volume, network_volume, transport, request
            )
            assert "error" not in proposed and proposed["state"] == "recorded"
            action = UUID(proposed["actionId"])
            record = action_as_producer(
                journal,
                source_volume,
                network_volume,
                transport,
                {**request, "operation": "inspect", "actionId": str(action)},
            )
            approval = UUID(record["approvalRef"])
            pending = owner_api.read(approval)
            assert pending["state"] == "pending" and b.destination.effects == []
            granted = owner_api.change(
                approval, pending["revision"], command="grant", command_id=uuid4()
            )
            assert granted["state"] == "granted" and b.destination.effects == []

            def before_effect() -> None:
                # These are real external service reads at the destination,
                # after source SQL commits and before the business effect.
                observed.append(
                    {
                        "records": read_record_page(journal, after_sequence=0, limit=64)["records"],
                        "approval": owner_api.read(approval),
                    }
                )

            b.destination.before_effect = before_effect
            resume = {**request, "operation": "resume", "actionId": str(action)}
            result = action_as_producer(journal, source_volume, network_volume, transport, resume)
            assert "error" not in result, (
                "approved source claim has no independent consumption capture"
            )
            assert b.destination.effects == [{"amount": 1}] and len(observed) == 1
            consumed = owner_api.read(approval)
            assert consumed == observed[0]["approval"] and consumed["state"] == "consumed"
            assert consumed["actionIntentId"] == str(action)
            commits = [
                entry["record"]
                for entry in observed[0]["records"]
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("actionId") == str(action)
            ]
            assert len(commits) == 1
            commit = commits[0]
            capsule = commit["data"]
            consumption = capsule["approval"]
            assert consumption["approvalId"] == str(approval)
            assert consumption["beforeRevision"] == granted["revision"]
            assert consumption["afterRevision"] == consumed["revision"] == granted["revision"] + 1
            assert (
                consumption["bindingSha256"]
                == hashlib.sha256(rfc8785.dumps(granted["binding"])).hexdigest()
            )
            assert (
                consumption["beforeRecordSha256"]
                == hashlib.sha256(rfc8785.dumps(granted)).hexdigest()
            )
            assert (
                consumption["afterRecordSha256"]
                == hashlib.sha256(rfc8785.dumps(consumed)).hexdigest()
            )
            assert consumption["consumedAt"] == consumed["consumedAt"]
            assert (
                capsule["actionKeySha256"]
                == hashlib.sha256(request["actionKey"].encode()).hexdigest()
            )
            with base.operator.begin() as connection:
                claim, approval_claim = connection.execute(
                    text(
                        "SELECT a.claim_id,p.consumed_claim_id FROM control.broker_actions a "
                        "JOIN control.approvals p ON p.approval_id=:approval "
                        "WHERE a.action_id=:action"
                    ),
                    {"approval": approval, "action": action},
                ).one()
            assert str(claim) == str(approval_claim) == capsule["claimId"]
            assert result["receipt"]["effectState"] == "unknown"
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            assert read_restore_prefix(journal)["records"] == records
            serialized = rfc8785.dumps(records)
            assert b'"amount"' not in serialized and b"synthetic-secret" not in serialized
            journal.restart_custodian()
            assert (
                action_as_producer(journal, source_volume, network_volume, transport, resume)
                == result
            )
            assert owner_api.read(approval) == consumed and b.destination.effects == [{"amount": 1}]
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    finally:
        b.destination.before_effect = None
        if owner_api is not None:
            owner_api.close()
        if owner_tokens is not None:
            owner_tokens.close()
        journal.close()


@pytest.mark.parametrize(
    "authority_environment", ["approved-resume-custody-outage"], indirect=True, scope="module"
)
def test_approved_resume_publishes_committed_consumption_without_repeating_effect(
    approval_environment: Environment, tmp_path: Path
) -> None:
    """Resume exact consumed evidence after real custody loss without consuming or sending again."""
    b, base = approval_environment.broker, approval_environment.broker.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    owner_api = owner_tokens = None
    stopped = False
    try:
        owner_api, owner_tokens = _separate_owner_api(approval_environment)
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            # Ticket 48: the journal-profile service also captures its inbox and
            # outbox as ``delivery`` records with ``accounting`` queue facts.
            producer["scopes"] = ["accounting", "action", "deletion", "delivery", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        activate_policy(b, "require_approval")
        request, ca_pem = _action_request(b)
        with (
            _captured_owner_service(base, journal),
            source_profile(journal, base.agent_settings) as source_volume,
            source_network_profile(
                journal,
                base.gate.session,
                network_origin=base.gate.network.origin,
                issuer=base.gate.issuer,
                principal=base.gate.principal,
                ca_file=Path(base.agent_settings.database.ca_file),
            ) as network_volume,
            source_action_transport(
                journal, b.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
            action_gate(journal, tmp_path / "source-events") as gate,
        ):
            proposed = action_as_producer(
                journal, source_volume, network_volume, transport, request
            )
            assert "error" not in proposed
            action = UUID(proposed["actionId"])
            inspected = inspect_as_producer(
                journal, source_volume, network_volume, transport, request, action
            )
            approval = UUID(inspected["approvalRef"])
            pending = owner_api.read(approval)
            granted = owner_api.change(
                approval, pending["revision"], command="grant", command_id=uuid4()
            )
            resume = {**request, "operation": "resume", "actionId": str(action)}
            with action_actor(
                journal,
                source_volume,
                network_volume,
                transport,
                {**resume, "gate": "old", "gateIntent": True, "gateMembership": False},
                gate_directory=gate,
            ) as actor:
                wait_action_gate(gate, "old-ready", actor)
                (gate / "old-start").touch()
                wait_action_gate(gate, "old-intent", actor)
                before = action_records(read_restore_prefix(journal)["records"], str(action))
                intents = [entry for entry in before if entry["record"]["phase"] == "intent"]
                assert len(intents) == 1 and intents[0]["record"]["scopes"] == ["action"]
                with base.operator.begin() as connection:
                    assert (
                        connection.execute(
                            text("SELECT claim_id FROM control.broker_actions WHERE action_id=:id"),
                            {"id": action},
                        ).scalar_one()
                        is None
                    )
                assert owner_api.read(approval) == granted
                journal.stop_custodian()
                stopped = True
                (gate / "old-intent-release").touch()
                unavailable = actor.result()
            assert unavailable == {"error": "journal_unavailable", "status": 503}
            consumed = owner_api.read(approval)
            assert (
                consumed["state"] == "consumed" and consumed["revision"] == granted["revision"] + 1
            )
            assert b.destination.effects == []
            with base.operator.begin() as connection:
                committed = connection.execute(
                    text(
                        "SELECT a.claim_id,a.claimed_at,r.capsule,r.intent_receipt,"
                        "r.terminal_receipt "
                        "FROM control.broker_actions a JOIN control.recovery_action_claims r "
                        "USING(action_id) WHERE a.action_id=:id"
                    ),
                    {"id": action},
                ).one()
                # Authenticated owner reads have their own independently charged
                # proof-replay entries; isolate the action's storage reservation.
                quota = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes-(SELECT coalesce(sum(logical_bytes),0) "
                            "FROM control.proof_replay),payload_bytes "
                            "FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            assert committed.claim_id == action and committed.terminal_receipt is None
            assert committed.capsule["approval"]["consumedAt"] == consumed["consumedAt"]
            inspected = inspect_as_producer(
                journal, source_volume, network_volume, transport, request, action
            )
            assert inspected["state"] == "uncertain"
            journal.start_custodian()
            stopped = False
            with action_gate(journal, tmp_path / "retry-events") as retry_gate:
                with (
                    action_actor(
                        journal,
                        source_volume,
                        network_volume,
                        transport,
                        {**resume, "gate": "old", "gateCommit": True},
                        gate_directory=retry_gate,
                    ) as first,
                    action_actor(
                        journal,
                        source_volume,
                        network_volume,
                        transport,
                        {**resume, "gate": "new", "gateCommit": True},
                        gate_directory=retry_gate,
                    ) as second,
                ):
                    wait_action_gate(retry_gate, "old-ready", first, second)
                    wait_action_gate(retry_gate, "new-ready", first, second)
                    (retry_gate / "old-start").touch()
                    (retry_gate / "new-start").touch()
                    wait_action_gate(retry_gate, "old-commit", first, second)
                    wait_action_gate(retry_gate, "new-commit", first, second)
                    # Both callers reached the real custody SDK from the same
                    # already-consumed claim before either publishes its terminal.
                    (retry_gate / "old-commit-release").touch()
                    (retry_gate / "new-commit-release").touch()
                    retried = first.result()
                    assert (
                        retried
                        == second.result()
                        == {"actionId": str(action), "state": "uncertain", "receipt": None}
                    )
            assert owner_api.read(approval) == consumed and b.destination.effects == []
            after = action_records(read_restore_prefix(journal)["records"], str(action))
            assert len(after) == len(before) + 1
            assert after[-1]["record"]["data"] == {
                **committed.capsule,
                "intentHash": intents[0]["recordHash"],
            }
            with base.operator.begin() as connection:
                current = connection.execute(
                    text(
                        "SELECT a.claim_id,a.claimed_at,r.capsule,r.intent_receipt,"
                        "r.terminal_receipt "
                        "FROM control.broker_actions a JOIN control.recovery_action_claims r "
                        "USING(action_id) WHERE a.action_id=:id"
                    ),
                    {"id": action},
                ).one()
                assert (
                    tuple(
                        connection.execute(
                            text(
                                "SELECT control_bytes-(SELECT coalesce(sum(logical_bytes),0) "
                                "FROM control.proof_replay),payload_bytes "
                                "FROM control.storage_usage "
                                "WHERE singleton"
                            )
                        ).one()
                    )
                    == quota
                )
            assert (
                current.claim_id == committed.claim_id
                and current.claimed_at == committed.claimed_at
            )
            assert (
                current.capsule == committed.capsule
                and current.intent_receipt == committed.intent_receipt
            )
            assert current.terminal_receipt is not None
            journal.restart_custodian()
            assert (
                action_as_producer(journal, source_volume, network_volume, transport, resume)
                == retried
            )
            assert owner_api.read(approval) == consumed and b.destination.effects == []
            assert action_records(read_restore_prefix(journal)["records"], str(action)) == after
    finally:
        # start_custodian is intentionally separate from a logical retry. Closing
        # the fixture also handles a daemon stopped at an earlier failed assertion.
        if stopped:
            journal.start_custodian()
        if owner_api is not None:
            owner_api.close()
        if owner_tokens is not None:
            owner_tokens.close()
        journal.close()


@pytest.mark.parametrize(
    "authority_environment,withdrawal",
    [("approved-claim-revocation", "revoke"), ("approved-claim-expiry", "expire")],
    indirect=["authority_environment"],
    scope="module",
)
def test_withdrawn_grant_between_intent_and_claim_cannot_be_consumed(
    approval_environment: Environment, tmp_path: Path, withdrawal: str
) -> None:
    """A real owner withdrawal after reservation still denies the owning SQL claim."""
    from datetime import UTC, datetime, timedelta

    b, base = approval_environment.broker, approval_environment.broker.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    owner_api = owner_tokens = None
    try:
        owner_api, owner_tokens = _separate_owner_api(approval_environment)
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            # Ticket 48: the journal-profile service also captures its inbox and
            # outbox as ``delivery`` records with ``accounting`` queue facts.
            producer["scopes"] = ["accounting", "action", "deletion", "delivery", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        activate_policy(b, "require_approval")
        request, ca_pem = _action_request(b)
        effects = list(b.destination.effects)
        with (
            _captured_owner_service(base, journal),
            source_profile(journal, base.agent_settings) as source_volume,
            source_network_profile(
                journal,
                base.gate.session,
                network_origin=base.gate.network.origin,
                issuer=base.gate.issuer,
                principal=base.gate.principal,
                ca_file=Path(base.agent_settings.database.ca_file),
            ) as network_volume,
            source_action_transport(
                journal, b.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
            action_gate(journal, tmp_path / "withdrawal-events") as gate,
        ):
            proposed = action_as_producer(
                journal, source_volume, network_volume, transport, request
            )
            assert "error" not in proposed
            action = UUID(proposed["actionId"])
            inspected = inspect_as_producer(
                journal, source_volume, network_volume, transport, request, action
            )
            approval = UUID(inspected["approvalRef"])
            pending = owner_api.read(approval)
            expires = datetime.now(UTC) + timedelta(seconds=14)
            granted = owner_api.change(
                approval,
                pending["revision"],
                command="grant",
                command_id=uuid4(),
                expires_at=expires.isoformat().replace("+00:00", "Z")
                if withdrawal == "expire"
                else None,
            )
            resume = {**request, "operation": "resume", "actionId": str(action)}
            with action_actor(
                journal,
                source_volume,
                network_volume,
                transport,
                {**resume, "gate": "old", "gateIntent": True, "gateMembership": False},
                gate_directory=gate,
            ) as actor:
                wait_action_gate(gate, "old-ready", actor)
                (gate / "old-start").touch()
                wait_action_gate(gate, "old-intent", actor)
                reserved = action_records(read_restore_prefix(journal)["records"], str(action))
                intents = [entry for entry in reserved if entry["record"]["phase"] == "intent"]
                assert len(intents) == 1
                assert not any(entry["record"]["phase"] == "commit" for entry in reserved)
                if withdrawal == "revoke":
                    revoked = owner_api.change(
                        approval, granted["revision"], command="revoke", command_id=uuid4()
                    )
                    assert revoked["state"] == "revoked"
                else:
                    # Wait against the real granted wall clock. No source clock
                    # or stored permission is rewritten by this harness.
                    while datetime.now(UTC) <= expires:
                        time.sleep(0.05)
                    assert owner_api.read(approval)["state"] == "expired"
                (gate / "old-intent-release").touch()
                denied = actor.result()
            assert denied == {"error": "approval_unavailable", "status": 403}
            assert owner_api.read(approval)["state"] == (
                "revoked" if withdrawal == "revoke" else "expired"
            )
            with base.operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT claim_id FROM control.broker_actions WHERE action_id=:id"),
                        {"id": action},
                    ).scalar_one()
                    is None
                )
                assert (
                    connection.execute(
                        text(
                            "SELECT count(*) FROM control.recovery_action_claims "
                            "WHERE action_id=:id"
                        ),
                        {"id": action},
                    ).scalar_one()
                    == 0
                )
            assert b.destination.effects == effects
            # No invented abort or terminal frees the independently reserved
            # transaction. The unresolved intent continues to require quarantine.
            journal.restart_custodian()
            assert action_records(read_restore_prefix(journal)["records"], str(action)) == reserved
    finally:
        if owner_api is not None:
            owner_api.close()
        if owner_tokens is not None:
            owner_tokens.close()
        journal.close()
