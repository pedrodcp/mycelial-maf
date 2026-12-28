"""Retain observed broker outcomes independently without asserting business effects."""

from __future__ import annotations

import hashlib
import os
import platform
from pathlib import Path

import pytest
import rfc8785

from tests.integration.test_broker_postgres import Environment
from tests.integration.test_broker_postgres import authority_environment as _authority_environment
from tests.integration.test_broker_postgres import environment as _broker_environment
from tests.integration.test_recovery_action_postgres import _action_request
from tools.recovery_accounting_fixture import source_network_profile
from tools.recovery_action_fixture import action_as_producer, source_action_transport
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix

authority_environment = _authority_environment
broker_environment = _broker_environment

pytestmark = [
    pytest.mark.acceptance("A53", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACTION_OUTCOME_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed source, real HTTPS/membership, TLS PG and independent custody",
    ),
]


def test_observed_action_receipt_has_independent_custody_before_acknowledgement(
    broker_environment: Environment,
) -> None:
    """A returned HTTP observation survives primary loss without proving an effect absent."""
    e, base = broker_environment, broker_environment.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            # The broker body has an independently captured first retention bound.
            producer["scopes"] = ["action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(e)
        with (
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
                journal, e.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
        ):
            result = action_as_producer(journal, source_volume, network_volume, transport, request)
            assert "error" not in result
            assert e.destination.effects == [{"amount": 1}]
            receipt = result["receipt"]
            assert receipt["outcome"] == "succeeded" and receipt["effectState"] == "unknown"
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            observed = [
                entry["record"]
                for entry in records
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "action_observed"
            ]
            assert len(observed) == 1, "returned action receipt has no independent outcome custody"
            capsule = observed[0]["data"]
            assert capsule["actionId"] == result["actionId"]
            assert capsule["receiptSha256"] == hashlib.sha256(rfc8785.dumps(receipt)).hexdigest()
            assert capsule["outcome"] == receipt["outcome"]
            assert capsule["effectState"] == "unknown"
            assert capsule["observedAt"] == receipt["observedAt"]
            assert read_restore_prefix(journal)["records"] == records
            serialized = rfc8785.dumps(records)
            assert b'"amount"' not in serialized and b"synthetic-secret" not in serialized
            journal.restart_custodian()
            assert (
                action_as_producer(journal, source_volume, network_volume, transport, request)
                == result
            )
            assert e.destination.effects == [{"amount": 1}]
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    finally:
        journal.close()


@pytest.mark.parametrize(
    "authority_environment,fault",
    [("outcome-custody-outage", "outage"), ("outcome-lost-marker", "lost-marker")],
    indirect=["authority_environment"],
    scope="module",
)
def test_observed_receipt_retry_preserves_effect_and_clock_after_real_fault(
    broker_environment: Environment,
    tmp_path: Path,
    fault: str,
) -> None:
    """Recover actual observed evidence after daemon loss or source exit, never send again."""
    import time
    from uuid import UUID

    from sqlalchemy import text

    from mycelial.identity.models import AuthenticatedIdentity
    from mycelial.services.origins import OriginStore
    from mycelial.services.settings import ServiceFault
    from tools.recovery_action_fixture import (
        action_actor,
        action_gate,
        action_records,
        inspect_as_producer,
        remove_expired_content,
        wait_action_gate,
    )

    e, base = broker_environment, broker_environment.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    stopped = False
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(e, lifetime_seconds=30)
        with (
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
                journal, e.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
            action_gate(journal, tmp_path / "source-events") as gate,
        ):
            if fault == "lost-marker":
                result = action_as_producer(
                    journal,
                    source_volume,
                    network_volume,
                    transport,
                    {**request, "interruptAfterTerminal": True, "terminalKind": "action_observed"},
                )
                assert result.get("interruptedAfterTerminal") is True
                action = UUID(result["actionId"])
                before = read_record_page(journal, after_sequence=0, limit=64)["records"]
            else:
                with action_actor(
                    journal,
                    source_volume,
                    network_volume,
                    transport,
                    {
                        **request,
                        "gate": "old",
                        "gateMembership": False,
                        "gateCommit": True,
                        "terminalKind": "action_observed",
                    },
                    gate_directory=gate,
                ) as actor:
                    wait_action_gate(gate, "old-ready", actor)
                    (gate / "old-start").touch()
                    wait_action_gate(gate, "old-commit", actor)
                    before = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    claims = [
                        entry["record"]
                        for entry in before
                        if entry["record"]["phase"] == "commit"
                        and entry["record"]["data"].get("kind") == "action_claimed"
                    ]
                    assert len(claims) == 1
                    observations = [
                        entry["record"]
                        for entry in action_records(before, claims[0]["data"]["actionId"])
                        if entry["record"]["phase"] == "intent"
                        and entry["record"]["transactionId"] != claims[0]["transactionId"]
                    ]
                    assert len(observations) == 1
                    action = UUID(claims[0]["data"]["actionId"])
                    assert observations[0]["entities"] == [
                        {"family": "broker_actions", "id": str(action)}
                    ]
                    journal.stop_custodian()
                    stopped = True
                    (gate / "old-commit-release").touch()
                    assert actor.result() == {"error": "journal_unavailable", "status": 503}
            assert e.destination.effects == [{"amount": 1}]
            with base.operator.begin() as connection:
                committed = connection.execute(
                    text(
                        "SELECT a.claim_id,a.claimed_at,a.receipt,a.response_status,"
                        "r.capsule,r.intent_receipt,r.terminal_receipt "
                        "FROM control.broker_actions a JOIN control.recovery_action_observations r "
                        "USING(action_id) WHERE a.action_id=:id"
                    ),
                    {"id": action},
                ).one()
            assert committed.terminal_receipt is None
            assert committed.receipt["effectState"] == "unknown"
            assert (
                committed.capsule["receiptSha256"]
                == hashlib.sha256(rfc8785.dumps(committed.receipt)).hexdigest()
            )
            # Real expiry and cleanup remove parameters; historical publication
            # remains possible from retained control evidence alone.
            owner = AuthenticatedIdentity(
                UUID(int=301), UUID(base.agent_settings.instance_id), "harness", "fresh"
            )
            deadline = time.monotonic() + 35
            while True:
                try:
                    OriginStore(base.authority.store).read(
                        owner, UUID(request["parametersRef"]["artifactId"])
                    )
                except ServiceFault as error:
                    assert error.code == "content_expired"
                    break
                assert time.monotonic() < deadline
                time.sleep(0.05)
            remove_expired_content(base.authority.store)
            inspected = inspect_as_producer(
                journal, source_volume, network_volume, transport, request, action
            )
            assert inspected["contentAvailable"] is False
            with base.operator.begin() as connection:
                quota = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            if stopped:
                journal.start_custodian()
                stopped = False
            with action_gate(journal, tmp_path / "retry-events") as retry_gate:
                with (
                    action_actor(
                        journal,
                        source_volume,
                        network_volume,
                        transport,
                        {
                            **request,
                            "gate": "old",
                            "gateCommit": True,
                            "terminalKind": "action_observed",
                        },
                        gate_directory=retry_gate,
                    ) as first,
                    action_actor(
                        journal,
                        source_volume,
                        network_volume,
                        transport,
                        {
                            **request,
                            "gate": "new",
                            "gateCommit": True,
                            "terminalKind": "action_observed",
                        },
                        gate_directory=retry_gate,
                    ) as second,
                ):
                    wait_action_gate(retry_gate, "old-ready", first, second)
                    wait_action_gate(retry_gate, "new-ready", first, second)
                    (retry_gate / "old-start").touch()
                    (retry_gate / "new-start").touch()
                    wait_action_gate(retry_gate, "old-commit", first, second)
                    wait_action_gate(retry_gate, "new-commit", first, second)
                    (retry_gate / "old-commit-release").touch()
                    (retry_gate / "new-commit-release").touch()
                    retried = first.result()
                    assert retried == second.result()
            assert retried == {
                "actionId": str(action),
                "state": "uncertain",
                "receipt": committed.receipt,
            }
            after = action_records(read_restore_prefix(journal)["records"], str(action))
            assert len(after) == len(action_records(before, str(action))) + (
                1 if fault == "outage" else 0
            )
            assert after[-1]["record"]["data"] == {
                **committed.capsule,
                "intentHash": committed.intent_receipt["recordHash"],
            }
            with base.operator.begin() as connection:
                current = connection.execute(
                    text(
                        "SELECT a.claim_id,a.claimed_at,a.receipt,a.response_status,"
                        "r.capsule,r.intent_receipt,r.terminal_receipt "
                        "FROM control.broker_actions a JOIN control.recovery_action_observations r "
                        "USING(action_id) WHERE a.action_id=:id"
                    ),
                    {"id": action},
                ).one()
                assert (
                    tuple(
                        connection.execute(
                            text(
                                "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                                "WHERE singleton"
                            )
                        ).one()
                    )
                    == quota
                )
            assert tuple(current[:-1]) == tuple(committed[:-1])
            assert current.terminal_receipt is not None
            assert e.destination.effects == [{"amount": 1}]
            journal.restart_custodian()
            assert action_records(read_restore_prefix(journal)["records"], str(action)) == after
            assert (
                action_as_producer(journal, source_volume, network_volume, transport, request)
                == retried
            )
            assert e.destination.effects == [{"amount": 1}]
    finally:
        if stopped:
            journal.start_custodian()
        journal.close()


@pytest.mark.parametrize(
    "authority_environment", ["outcome-enrollment-race"], indirect=True, scope="module"
)
def test_legacy_receipt_cannot_commit_after_concurrent_source_enrollment(
    broker_environment: Environment,
    tmp_path: Path,
) -> None:
    """Pause after real observation preparation COMMIT, then enroll another producer."""
    from uuid import uuid4

    from sqlalchemy import text

    from tools.recovery_action_fixture import action_actor, action_gate, wait_action_gate

    e, base = broker_environment, broker_environment.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(e)
        key_hash = hashlib.sha256(request["actionKey"].encode()).hexdigest()
        with (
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
                journal, e.manifest.model_dump(mode="json"), ca_pem
            ) as transport,
            action_gate(journal, tmp_path / "enrollment-events") as gate,
        ):
            with action_actor(
                journal,
                source_volume,
                network_volume,
                transport,
                {
                    **request,
                    "gate": "old",
                    "omitProfile": True,
                    "gateMembership": False,
                    "gateObservationPreparation": True,
                },
                gate_directory=gate,
            ) as old:
                wait_action_gate(gate, "old-ready", old)
                (gate / "old-start").touch()
                wait_action_gate(gate, "old-observed", old)
                # Real HTTPS, the actual enrollment SELECT and its preparation
                # COMMIT have returned. Earlier response-retention transactions
                # are deliberately excluded. No source SQL transaction is open.
                with base.operator.begin() as connection:
                    assert (
                        connection.execute(
                            text("SELECT count(*) FROM control.recovery_action_enrollment")
                        ).scalar_one()
                        == 0
                    )
                    row = connection.execute(
                        text(
                            "SELECT action_id,claim_id,receipt FROM control.broker_actions "
                            "WHERE action_key_sha256=:key"
                        ),
                        {"key": key_hash},
                    ).one()
                assert row.claim_id is not None and row.receipt is None
                assert e.destination.effects == [{"amount": 1}]
                new = action_as_producer(
                    journal,
                    source_volume,
                    network_volume,
                    transport,
                    {
                        **request,
                        "actionKey": uuid4().hex,
                        "interruptBeforeTerminal": True,
                        "terminalKind": "action_claimed",
                    },
                )
                # The new producer stops after its claim, so it sends nothing.
                assert new.get("interruptedBeforeTerminal") is True, new
                # Real configured producer enrollment must commit while the old
                # producer is held; this also demonstrates it holds no SQL lock.
                with base.operator.begin() as connection:
                    assert (
                        connection.execute(
                            text("SELECT count(*) FROM control.recovery_action_enrollment")
                        ).scalar_one()
                        == 1
                    )
                (gate / "old-observed-release").touch()
                legacy = old.result()
            with base.operator.begin() as connection:
                receipt = connection.execute(
                    text("SELECT receipt FROM control.broker_actions WHERE action_id=:id"),
                    {"id": row.action_id},
                ).scalar_one()
            assert receipt is None, (
                "legacy caller acknowledged an uncaptured outcome after enrollment"
            )
            assert legacy == {"error": "journal_profile_required", "status": 503}
            assert e.destination.effects == [{"amount": 1}]
    finally:
        journal.close()
