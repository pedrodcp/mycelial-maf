"""Exercise storage and publisher proof through authenticated network enrollment."""

from __future__ import annotations

import json
import os
import platform
from typing import Any
from uuid import uuid4

import httpx2
import pytest
from psycopg import sql
from sqlalchemy import Engine, text

from mycelial.services.database import create_pool
from tools.network_fixture import NetworkFixture
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_quota_fixture import release_quota_terminal, wait_for_quota_rollback
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed TLS network API, PostgreSQL and independent custody",
    ),
]


def _start_accounting_custodian(journal: RecoveryJournalFixture) -> None:
    registry = journal.read_registry()
    registry["registryRevision"] += 1
    for source in registry["authorities"][0]["sources"]:
        source["scopes"] = (
            ["accounting"] if source["role"] == "producer" else ["accounting", "fencing"]
        )
    journal.replace_registry(registry)
    journal.start_custodian()


def _quota_snapshot(engine: Engine, principal: str) -> tuple[dict[str, Any], int]:
    """Observe the committed business state and check the replay subcounter."""
    with engine.begin() as connection:
        state = dict(
            connection.execute(
                text("""
                    SELECT control_bytes-proof_replay_bytes AS durable_control_bytes,payload_bytes,
                        proof_replay_bytes,
                        (SELECT coalesce(sum(logical_bytes),0) FROM control.proof_replay)
                            AS replay_row_bytes,
                        (SELECT count(*) FROM control.memberships) AS memberships,
                        (SELECT count(*) FROM control.commands) AS commands,
                        (SELECT count(*) FROM control.publication_usage) AS publishers,
                        (SELECT count(*) FROM control.recovery_accounting_changes) AS relays,
                        (SELECT count(*) FROM control.recovery_accounting_changes
                            WHERE terminal_receipt IS NOT NULL) AS published_relays,
                        (SELECT control_bytes FROM control.publication_usage
                            WHERE principal_id=:principal) AS publisher_control_bytes,
                        (SELECT payload_bytes FROM control.publication_usage
                            WHERE principal_id=:principal) AS publisher_payload_bytes
                    FROM control.storage_usage WHERE singleton
                """),
                {"principal": principal},
            )
            .mappings()
            .one()
        )
    replay_bytes = int(state.pop("proof_replay_bytes"))
    assert replay_bytes == state.pop("replay_row_bytes")
    return state, replay_bytes


def test_pending_quota_blocks_competing_enrollment_and_exact_retry_reuses_charge() -> None:
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    journal = None
    try:
        settings = fixture.provision_network()
        journal = RecoveryJournalFixture.start(
            authority_id=settings.instance_id,
            authority_kind="network",
            total_bytes=67_108_864,
        )
        _start_accounting_custodian(journal)
        container = start_service(
            fixture,
            settings,
            os.environ["MYCELIAL_SERVICE_IMAGE"],
            accounting_journal=journal,
            hold_publisher_quota=True,
        )
        request = {
            "commandId": str(uuid4()),
            "networkId": settings.network_id,
            "agentId": fixture.agent_id,
            "principalId": fixture.agent_principal_id,
            "apiBaseUri": "https://private-first-publisher.example.test/",
        }
        competing = request | {
            "commandId": str(uuid4()),
            "agentId": fixture.second_agent_id,
            "principalId": fixture.second_principal_id,
            "apiBaseUri": "https://private-second-publisher.example.test/",
        }
        engine = create_pool(settings.database, 1, control=False)
        try:
            with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=15) as http:
                first = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert first.status_code == 503, first.text
                with engine.begin() as connection:
                    occupied = connection.execute(
                        text("""
                        SELECT principal_id::text,control_bytes,payload_bytes
                        FROM control.publication_usage ORDER BY principal_id
                    """)
                    ).all()
                    assert len(occupied) == 1 and occupied[0][0] == fixture.agent_principal_id
                    assert (
                        connection.execute(
                            text("""
                        SELECT count(*) FROM control.recovery_accounting_changes
                        WHERE terminal_receipt IS NULL
                    """)
                        ).scalar_one()
                        == 2
                    )
                refused = fixture.agent_request(
                    http, settings, "POST", "enrollment", competing, second=True
                )
                assert refused.status_code == 503, refused.text
                with engine.begin() as connection:
                    assert (
                        connection.execute(
                            text("SELECT count(*) FROM control.memberships")
                        ).scalar_one()
                        == 1
                    )
                    assert (
                        connection.execute(
                            text("SELECT count(*) FROM control.publication_usage")
                        ).scalar_one()
                        == 1
                    )
                release_quota_terminal(fixture, container)
                acknowledged = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert acknowledged.status_code == 202, acknowledged.text
                replay = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert replay.json() == acknowledged.json()
                with engine.begin() as connection:
                    assert (
                        connection.execute(
                            text("""
                        SELECT principal_id::text,control_bytes,payload_bytes
                        FROM control.publication_usage ORDER BY principal_id
                    """)
                        ).all()
                        == occupied
                    )
                accepted = fixture.agent_request(
                    http, settings, "POST", "enrollment", competing, second=True
                )
                assert accepted.status_code == 202, accepted.text
        finally:
            engine.dispose()
        fixture.docker("stop", "--time", "1", container)
        # Only this NetworkFixture invocation owns this generated database.
        with fixture.connect() as administrator:
            administrator.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(
                    sql.Identifier(settings.database.name)
                )
            )
            assert (
                administrator.execute(
                    "SELECT 1 FROM pg_database WHERE datname=%s", (settings.database.name,)
                ).fetchone()
                is None
            )
        retained = read_restore_prefix(journal)
        assert "records" in retained, retained
        terminals = [
            entry["record"]["data"]
            for entry in retained["records"]
            if entry["record"]["phase"] == "commit"
        ]
        publisher_subjects = [
            entry["plan"]["subjectId"]
            for entry in terminals
            if entry["plan"]["operation"] == "publisher_adjustment"
        ]
        assert publisher_subjects == [fixture.agent_principal_id, fixture.second_principal_id]
        assert "private-first-publisher" not in json.dumps(retained)
        assert retained["checkpoint"]["coverageScopes"] == []
    finally:
        fixture.close()
        if journal is not None:
            journal.close()


def test_enrollment_rollback_reuses_signed_quota_intents_with_a_fresh_proof() -> None:
    fixture = NetworkFixture.start()
    assert isinstance(fixture, NetworkFixture)
    journal = None
    try:
        settings = fixture.provision_network()
        journal = RecoveryJournalFixture.start(
            authority_id=settings.instance_id,
            authority_kind="network",
            total_bytes=67_108_864,
        )
        _start_accounting_custodian(journal)
        image = os.environ["MYCELIAL_SERVICE_IMAGE"]
        command = uuid4()
        principal = fixture.agent_principal_id
        request = {
            "commandId": str(command),
            "networkId": settings.network_id,
            "agentId": fixture.agent_id,
            "principalId": principal,
            "apiBaseUri": "https://private-rollback-publisher.example.test/",
        }
        contender = request | {
            "commandId": str(uuid4()),
            "agentId": fixture.second_agent_id,
            "principalId": fixture.second_principal_id,
            "apiBaseUri": "https://private-rollback-contender.example.test/",
        }
        container = start_service(
            fixture,
            settings,
            image,
            accounting_journal=journal,
            interrupt_quota_before_commit=command,
        )
        engine = create_pool(settings.database, 1, control=False)
        try:
            baseline, original_replay_bytes = _quota_snapshot(engine, principal)
            with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=15) as http:
                with pytest.raises(httpx2.TransportError):
                    fixture.agent_request(http, settings, "POST", "enrollment", request)
                wait_for_quota_rollback(fixture, container)
                rolled_back, crash_replay_bytes = _quota_snapshot(engine, principal)
                assert rolled_back == baseline
                assert crash_replay_bytes > original_replay_bytes

                # Verify independent signed custody after source exit, before any business retry.
                initial = read_restore_prefix(journal)
                assert "records" in initial, initial
                genesis, *intents = initial["records"]
                assert genesis["record"]["phase"] == "epoch_open"
                assert len(intents) == 2
                assert {item["record"]["phase"] for item in intents} == {"intent"}
                subjects = {
                    (
                        item["record"]["data"]["plan"]["operation"],
                        item["record"]["data"]["plan"]["subjectId"],
                    )
                    for item in intents
                }
                assert subjects == {
                    ("storage_adjustment", settings.instance_id),
                    ("publisher_adjustment", principal),
                }
                assert (
                    len({item["record"]["data"]["plan"]["ownerOperationId"] for item in intents})
                    == 1
                )

                start_service(fixture, settings, image, accounting_journal=journal)
                denied = fixture.agent_request(
                    http, settings, "POST", "enrollment", contender, second=True
                )
                assert denied.status_code == 503, denied.text
                still_pending, contender_replay_bytes = _quota_snapshot(engine, principal)
                assert still_pending == baseline
                assert contender_replay_bytes > crash_replay_bytes

                # The fixture obtains a new DPoP proof for both this retry and the exact replay.
                acknowledged = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert acknowledged.status_code == 202, acknowledged.text
                assert acknowledged.json()["state"] == "requested"
                committed, retry_replay_bytes = _quota_snapshot(engine, principal)
                assert retry_replay_bytes > contender_replay_bytes
                assert (
                    committed["memberships"]
                    == committed["commands"]
                    == committed["publishers"]
                    == 1
                )
                assert committed["relays"] == committed["published_relays"] == 2
                replay = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert replay.status_code == 202 and replay.json() == acknowledged.json()
                unchanged, repeat_replay_bytes = _quota_snapshot(engine, principal)
                assert unchanged == committed
                assert repeat_replay_bytes > retry_replay_bytes
        finally:
            engine.dispose()

        complete = read_restore_prefix(journal)
        assert "records" in complete, complete
        final_genesis, *records = complete["records"]
        assert final_genesis == genesis
        assert len(records) == 4
        assert [item for item in records if item["record"]["phase"] == "intent"] == intents
        terminals = {
            item["record"]["transactionId"]: item["record"]
            for item in records
            if item["record"]["phase"] == "commit"
        }
        assert len(terminals) == 2
        for item in intents:
            intent = item["record"]
            terminal = terminals[intent["transactionId"]]
            plan, completion = intent["data"]["plan"], terminal["data"]
            assert terminal["producerServiceId"] == intent["producerServiceId"]
            assert terminal["producerKeyId"] == intent["producerKeyId"]
            assert terminal["bindingSha256"] == intent["bindingSha256"]
            assert completion["intentHash"] == item["recordHash"] and completion["plan"] == plan
            before, after = plan["before"], completion["after"]
            control, payload = (
                ("durable_control_bytes", "payload_bytes")
                if plan["operation"] == "storage_adjustment"
                else ("publisher_control_bytes", "publisher_payload_bytes")
            )
            assert (before["controlBytes"], before["payloadBytes"]) == (
                baseline[control] or 0,
                baseline[payload] or 0,
            )
            assert (after["controlBytes"], after["payloadBytes"]) == (
                committed[control],
                committed[payload],
            )
            assert after["controlCharged"] == after["controlBytes"] - before["controlBytes"] > 0
            assert after["payloadCharged"] == after["payloadBytes"] - before["payloadBytes"] > 0
            assert after["controlReleased"] == after["payloadReleased"] == 0
        assert "private-rollback-" not in json.dumps(complete)
        assert complete["checkpoint"]["coverageScopes"] == []
    finally:
        fixture.close()
        if journal is not None:
            journal.close()
