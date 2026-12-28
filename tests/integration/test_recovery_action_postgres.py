"""Observe independent action custody at the actual destination before an HTTPS effect.

The broker's installed context seam is the approved compatibility harness. Source
SQL, protected content, membership, producer identity and the destination remain
real; no journal record or transport outcome is supplied by a worker or peer.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import ssl
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference
from mycelial.services.database import create_pool
from mycelial.services.origins import OriginStore
from mycelial.services.retention import RetentionStore
from mycelial.services.settings import ServiceFault
from tests.integration.test_broker_postgres import Environment
from tests.integration.test_broker_postgres import authority_environment as _authority_environment
from tests.integration.test_broker_postgres import environment as _broker_environment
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
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix

authority_environment = _authority_environment
broker_environment = _broker_environment

pytestmark = [
    pytest.mark.acceptance("A53", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_ACTION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed broker, real HTTPS/membership, TLS PG and independent custody",
    ),
]


def _action_request(e: Environment, *, lifetime_seconds: int = 300) -> tuple[dict[str, Any], str]:
    """Register real owner content and bind it to the installed fixture session."""
    base = e.authority
    identity = AuthenticatedIdentity(
        UUID(int=301), UUID(base.agent_settings.instance_id), "harness", "fresh"
    )
    content = OriginStore(base.authority.store).register_original(
        identity,
        uuid4(),
        rfc8785.dumps({"amount": 1}),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(seconds=lifetime_seconds),
        allow_minimal_control=True,
    )
    reference = {
        "ownerAgentId": base.agent_settings.instance_id,
        "artifactId": str(content.artifact_id),
        "sha256": content.origin_ref["sha256"],
    }
    # This is the same protected installed-context fixture as the broker
    # compatibility suite. Runtime has SELECT only and cannot mint sessions.
    with base.operator.begin() as connection:
        row = connection.execute(
            text("SELECT record FROM payload.compatibility_broker_jobs WHERE session_sha256=:id"),
            {"id": hashlib.sha256(e.session.encode()).hexdigest()},
        ).scalar_one()
        row.setdefault("allowedContentRefs", []).append(reference)
        connection.execute(
            text(
                "UPDATE payload.compatibility_broker_jobs SET record=CAST(:record AS jsonb) "
                "WHERE session_sha256=:id"
            ),
            {"record": json.dumps(row), "id": hashlib.sha256(e.session.encode()).hexdigest()},
        )
    key = uuid4().hex
    request = {
        "session": e.session,
        "actionKey": key,
        "adapterRef": definition_reference(e.manifest.model_dump(mode="json")),
        "parametersRef": reference,
        "peerAgentId": base.fixture.second_agent_id,
    }
    ca_pem = "".join(
        ssl.DER_cert_to_PEM_cert(cert) for cert in e.destination.tls.get_ca_certs(binary_form=True)
    )
    return request, ca_pem


def test_action_claim_is_independently_durable_before_destination_effect(
    broker_environment: Environment,
) -> None:
    """Retain the claim before HTTPS; an exact duplicate after restart never repeats it."""
    e = broker_environment
    base = e.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    observed: list[list[dict[str, Any]]] = []
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for registration in registry["authorities"][0]["sources"]:
            # The action body has a first retention bound before the claim.
            registration["scopes"] = ["accounting", "action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(e)
        request["captureAccounting"] = True
        key = request["actionKey"]

        def at_destination() -> None:
            # This observes the genuine external API boundary before its durable
            # business effect, not a mocked internal journal collaborator.
            observed.append(read_record_page(journal, after_sequence=0, limit=64)["records"])

        e.destination.before_effect = at_destination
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
            assert "error" not in result, result
            assert e.destination.effects == [{"amount": 1}] and len(observed) == 1
            claims = [
                entry["record"]
                for entry in observed[0]
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "action_claimed"
            ]
            assert len(claims) == 1, "HTTPS effect had no independently durable action claim"
            claim = claims[0]
            quota_receipts = [
                entry["record"]
                for entry in observed[0]
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("plan", {}).get("ownerOperationId")
                == claim["transactionId"]
            ]
            assert len(quota_receipts) == 1
            assert quota_receipts[0]["sequence"] < claim["sequence"]
            capsule = claim["data"]
            assert capsule["actionId"] == result["actionId"]
            bounds = [
                entry["record"]
                for entry in observed[0]
                if entry["record"]["phase"] == "commit"
                and entry["record"]["data"].get("kind") == "first_retention_bound"
                and entry["record"]["data"]["boundPlan"]["recordRef"]["recordKind"]
                == "broker_action"
            ]
            assert len(bounds) == 1
            bound = bounds[0]
            assert bound["data"]["boundPlan"]["recordRef"]["recordId"] == result["actionId"]
            assert bound["scopes"] == ["deletion"] and bound["sequence"] < claim["sequence"]
            assert capsule["actionKeySha256"] == hashlib.sha256(key.encode()).hexdigest()
            assert capsule["taskId"] == e.job["context"]["taskRef"]["taskId"]
            assert capsule["operationId"] == e.job["context"]["operationId"]
            assert capsule["jobId"] == e.job["jobId"] and capsule["generation"] == 1
            assert result["state"] == "uncertain"
            assert result["receipt"]["outcome"] == "succeeded"
            assert result["receipt"]["effectState"] == "unknown"
            state = journal.sdk("transaction", role="reader", transactionId=claim["transactionId"])
            assert state["state"] == "committed"
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            replay = read_restore_prefix(journal)
            assert replay["records"] == records and replay["checkpoint"]["coverageScopes"] == []
            serialized = rfc8785.dumps(records)
            assert key.encode() not in serialized and b"synthetic-secret" not in serialized
            assert b'"amount"' not in serialized
            journal.restart_custodian()
            assert (
                action_as_producer(journal, source_volume, network_volume, transport, request)
                == result
            )
            assert e.destination.effects == [{"amount": 1}] and len(observed) == 1
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    finally:
        e.destination.before_effect = None
        journal.close()


@pytest.mark.parametrize(
    "authority_environment", ["action-terminal-marker"], indirect=True, scope="module"
)
def test_concurrent_publication_retries_after_terminal_loss_and_parameter_expiry(
    broker_environment: Environment, tmp_path: Path
) -> None:
    """Join the same independent terminal after source loss without reviving expired data."""
    e, base = broker_environment, broker_environment.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(e, lifetime_seconds=20)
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
            interrupted = action_as_producer(
                journal,
                source_volume,
                network_volume,
                transport,
                {**request, "interruptAfterTerminal": True, "terminalKind": "action_claimed"},
            )
            assert interrupted.get("interruptedAfterTerminal") is True
            action = UUID(interrupted["actionId"])
            with base.operator.begin() as connection:
                before = connection.execute(
                    text(
                        "SELECT a.claim_id,a.claimed_at,r.capsule,r.intent_receipt,"
                        "r.terminal_receipt "
                        "FROM control.broker_actions a JOIN control.recovery_action_claims r "
                        "USING(action_id) WHERE a.action_id=:id"
                    ),
                    {"id": action},
                ).one()
                quota = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            assert before.claim_id == action and before.terminal_receipt is None
            transaction = before.intent_receipt["transactionId"]
            independent = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert (
                independent["state"] == "committed" and independent["terminalReceipt"] is not None
            )
            retained = read_record_page(journal, after_sequence=0, limit=64)["records"]
            assert e.destination.effects == []
            owner = AuthenticatedIdentity(
                UUID(int=301), UUID(base.agent_settings.instance_id), "harness", "fresh"
            )
            deadline = time.monotonic() + 25
            while True:
                try:
                    OriginStore(base.authority.store).read(
                        owner, UUID(request["parametersRef"]["artifactId"])
                    )
                except ServiceFault as error:
                    assert error.code == "content_expired"
                    break
                assert time.monotonic() < deadline, "parameters did not reach their original expiry"
                time.sleep(0.05)
            # The host actor has no journal profile: it removes the expired payload,
            # and leaves the publication of that removal to the configured source.
            with pytest.raises(ServiceFault, match="journal_capture_pending"):
                RetentionStore(base.authority.store).poll()
            inspect = {
                **request,
                "operation": "inspect",
                "actionId": str(action),
                "inspectDetails": True,
            }
            inspected = action_as_producer(
                journal, source_volume, network_volume, transport, inspect
            )
            assert inspected.get("contentAvailable") is False, inspected
            # Required expiry/removal can reclaim its own payload reservation.
            # Compare publication accounting only after that independent cleanup.
            with base.operator.begin() as connection:
                quota = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            with (
                action_actor(
                    journal,
                    source_volume,
                    network_volume,
                    transport,
                    {**request, "gate": "old", "gateCommit": True},
                    gate_directory=gate,
                ) as first,
                action_actor(
                    journal,
                    source_volume,
                    network_volume,
                    transport,
                    {**request, "gate": "new", "gateCommit": True},
                    gate_directory=gate,
                ) as second,
            ):
                wait_action_gate(gate, "old-ready", first, second)
                wait_action_gate(gate, "new-ready", first, second)
                (gate / "old-start").touch()
                (gate / "new-start").touch()
                wait_action_gate(gate, "old-commit", first, second)
                wait_action_gate(gate, "new-commit", first, second)
                # Both genuine callers have validated the same pending source
                # relay before either may request its exact independent receipt.
                with base.operator.begin() as connection:
                    assert (
                        connection.execute(
                            text(
                                "SELECT terminal_receipt FROM control.recovery_action_claims "
                                "WHERE action_id=:id"
                            ),
                            {"id": action},
                        ).scalar_one()
                        is None
                    )
                (gate / "old-commit-release").touch()
                (gate / "new-commit-release").touch()
                expected = {"actionId": str(action), "state": "uncertain", "receipt": None}
                assert first.result() == second.result() == expected
            with base.operator.begin() as connection:
                after = connection.execute(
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
                                "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                                "WHERE singleton"
                            )
                        ).one()
                    )
                    == quota
                )
            assert after.claim_id == before.claim_id and after.claimed_at == before.claimed_at
            assert after.capsule == before.capsule and after.intent_receipt == before.intent_receipt
            assert after.terminal_receipt == independent["terminalReceipt"]
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == retained
            assert read_restore_prefix(journal)["records"] == retained
            assert e.destination.effects == []
    finally:
        journal.close()


@pytest.mark.parametrize(
    "authority_environment", ["action-enrollment-race"], indirect=True, scope="module"
)
def test_legacy_broker_cannot_claim_after_concurrent_source_enrollment(
    broker_environment: Environment, tmp_path: Path
) -> None:
    """Recheck new enrollment in the claim transaction after real external membership I/O."""
    e, base = broker_environment, broker_environment.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    paused = False
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(e)
        before_effects = list(e.destination.effects)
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
            action_actor(
                journal,
                source_volume,
                network_volume,
                transport,
                {**request, "gate": "old", "omitProfile": True},
                gate_directory=gate,
            ) as old,
            action_actor(
                journal,
                source_volume,
                network_volume,
                transport,
                {**request, "actionKey": uuid4().hex, "gate": "new"},
                gate_directory=gate,
            ) as new,
        ):
            # Preload both producer processes so interpreter startup consumes
            # none of the existing five-second live-membership validity window.
            wait_action_gate(gate, "old-ready", old, new)
            wait_action_gate(gate, "new-ready", old, new)
            # The configured producer enrolls the first retention bounds before it
            # reads membership. Admit the legacy caller first, so only the later
            # action enrollment can stop its claim.
            (gate / "old-start").touch()
            wait_action_gate(gate, "old-membership", old, new)
            (gate / "new-start").touch()
            wait_action_gate(gate, "new-membership", old, new)
            with base.operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.recovery_action_enrollment")
                    ).scalar_one()
                    == 0
                )
            # Freeze actual custody, not its client. The configured producer
            # commits enrollment, then waits for its independent reservation.
            journal.pause_custodian()
            paused = True
            (gate / "new-network-release").touch()
            deadline = time.monotonic() + 3
            enrolled = False
            while time.monotonic() < deadline:
                with base.operator.begin() as connection:
                    enrolled = (
                        connection.execute(
                            text("SELECT count(*) FROM control.recovery_action_enrollment")
                        ).scalar_one()
                        == 1
                    )
                if enrolled:
                    break
                assert new.process.poll() is None, "new source exited before enrollment"
                time.sleep(0.01)
            assert enrolled, "configured source did not commit enrollment"
            (gate / "old-network-release").touch()
            result = old.result()
            # _before_send already denies HTTPS. This assertion instead requires
            # the owning source mutation itself to honor the new enrollment.
            with base.operator.begin() as connection:
                row = connection.execute(
                    text(
                        "SELECT action_id,claim_id,state FROM control.broker_actions "
                        "WHERE task_id=:task AND action_key_sha256=:key"
                    ),
                    {
                        "task": UUID(e.job["context"]["taskRef"]["taskId"]),
                        "key": hashlib.sha256(request["actionKey"].encode()).hexdigest(),
                    },
                ).one()
            assert row.claim_id is None, (
                "legacy caller committed an uncaptured claim after enrollment"
            )
            assert row.state == "recorded"
            assert result == {"error": "journal_profile_required", "status": 503}
            assert e.destination.effects == before_effects
            new.kill()
            journal.resume_custodian()
            paused = False
    finally:
        if paused:
            journal.resume_custodian()
        journal.close()


@pytest.mark.parametrize(
    "authority_environment", ["action-publication-retry"], indirect=True, scope="module"
)
def test_action_publication_retry_preserves_uncertain_claim_without_sending(
    broker_environment: Environment, tmp_path: Path
) -> None:
    """Retry the exact independently reserved source relay after genuine custody loss."""
    e, base = broker_environment, broker_environment.authority
    journal = RecoveryJournalFixture.start(authority_id=base.agent_settings.instance_id)
    gate_key = 73203109
    sql_gate = None
    fault_operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["action", "deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        request, ca_pem = _action_request(e)
        key_hash = hashlib.sha256(request["actionKey"].encode()).hexdigest()
        with base.operator.begin() as connection:
            # Only this generated synthetic digest selects the fault gate. No
            # caller-selected SQL, identifier or executable enters this function.
            connection.exec_driver_sql(f"""
                CREATE FUNCTION control.fixture_action_claim_gate() RETURNS trigger
                LANGUAGE plpgsql SET search_path=pg_catalog,control AS $$
                BEGIN
                    IF NEW.action_key_sha256='{key_hash}' AND OLD.claim_id IS NULL
                        AND NEW.claim_id IS NOT NULL THEN
                        PERFORM pg_advisory_xact_lock({gate_key});
                    END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER fixture_action_claim_gate BEFORE UPDATE OF claim_id
                    ON control.broker_actions FOR EACH ROW
                    EXECUTE FUNCTION control.fixture_action_claim_gate();
            """)  # noqa: S608 -- generated hex digest and fixed integer, not external input.
        # Keep the held fault gate separate from the fixture's single-connection
        # operator pool, which still observes source SQL without an extra grant.
        fault_operator = create_pool(
            base.fixture.operator_settings().model_copy(
                update={"name": base.agent_settings.database.name}
            ),
            1,
            control=False,
        )
        sql_gate = fault_operator.connect().execution_options(isolation_level="AUTOCOMMIT")
        sql_gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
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
            action_gate(journal, tmp_path / "source-events") as event_directory,
        ):
            with action_actor(
                journal,
                source_volume,
                network_volume,
                transport,
                {**request, "sqlGate": True},
                gate_directory=event_directory,
            ) as actor:
                try:
                    deadline = time.monotonic() + 15
                    blocked = None
                    while time.monotonic() < deadline:
                        with base.operator.begin() as connection:
                            blocked = connection.execute(
                                text(
                                    "SELECT a.pid FROM pg_locks l "
                                    "JOIN pg_stat_activity a USING(pid) "
                                    "WHERE l.locktype='advisory' AND l.objid=:key "
                                    "AND NOT l.granted "
                                    "AND a.usename=:role"
                                ),
                                {"key": gate_key, "role": base.agent_settings.database.role},
                            ).scalar_one_or_none()
                        if blocked is not None:
                            break
                        assert actor.process.poll() is None, "source exited before SQL gate"
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach its actual claim mutation"
                    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    intents = [
                        entry
                        for entry in records
                        if entry["record"]["phase"] == "intent"
                        and entry["record"]["scopes"] == ["action"]
                    ]
                    assert len(intents) == 1, "source mutation preceded its independent reservation"
                    intent = intents[0]["record"]
                    action = UUID(intent["entities"][0]["id"])
                    pending = journal.sdk(
                        "transaction", role="reader", transactionId=intent["transactionId"]
                    )
                    assert pending["state"] == "pending" and pending["terminalReceipt"] is None
                    journal.stop_custodian()
                finally:
                    sql_gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
                unavailable = actor.result()
            assert unavailable == {"error": "journal_unavailable", "status": 503}
            with base.operator.begin() as connection:
                committed = connection.execute(
                    text(
                        "SELECT a.claim_id,a.claimed_at,a.receipt,r.capsule,r.intent_receipt,"
                        "r.terminal_receipt FROM control.broker_actions a JOIN "
                        "control.recovery_action_claims r USING(action_id) WHERE a.action_id=:id"
                    ),
                    {"id": action},
                ).one()
                quota = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
            assert committed.claim_id == action and committed.terminal_receipt is None
            assert committed.receipt is None and e.destination.effects == []
            # Approved read-only uncertainty inspection remains available. Its
            # historical claim clock never asserts that HTTPS was actually sent.
            status = action_as_producer(
                journal,
                source_volume,
                network_volume,
                transport,
                {
                    **request,
                    "operation": "inspect",
                    "actionId": str(action),
                    "inspectDetails": True,
                },
            )
            assert status.get("state") == "uncertain" and status["receipt"] is None, status
            assert status["dispatchedAt"] == committed.claimed_at.isoformat().replace("+00:00", "Z")
            journal.start_custodian()
            retried = action_as_producer(journal, source_volume, network_volume, transport, request)
            assert "error" not in retried, "exact committed claim publication cannot resume"
            assert retried == {"actionId": str(action), "state": "uncertain", "receipt": None}
            completed = journal.sdk(
                "transaction", role="reader", transactionId=intent["transactionId"]
            )
            assert completed["state"] == "committed"
            assert completed["intentReceipt"] == pending["intentReceipt"]
            with base.operator.begin() as connection:
                after = connection.execute(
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
                                "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                                "WHERE singleton"
                            )
                        ).one()
                    )
                    == quota
                )
            assert after.claim_id == committed.claim_id and after.claimed_at == committed.claimed_at
            assert (
                after.capsule == committed.capsule
                and after.intent_receipt == committed.intent_receipt
            )
            assert after.terminal_receipt == completed["terminalReceipt"]
            assert e.destination.effects == []
            retained = read_record_page(journal, after_sequence=0, limit=64)["records"]
            assert len(retained) == len(records) + 1
            assert read_restore_prefix(journal)["records"] == retained
            journal.restart_custodian()
            assert (
                action_as_producer(journal, source_volume, network_volume, transport, request)
                == retried
            )
            assert e.destination.effects == []
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == retained
    finally:
        if sql_gate is not None:
            sql_gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            sql_gate.close()
        if fault_operator is not None:
            fault_operator.dispose()
        journal.close()
