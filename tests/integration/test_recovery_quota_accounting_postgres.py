"""Exercise quota proof through installed network and owner SDK boundaries."""

from __future__ import annotations

import json
import os
import platform
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest
from psycopg import sql
from sqlalchemy import Engine, text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.origins import ORIGIN_BYTES
from mycelial.services.recovery_accounting_changes import RELAY_BYTES
from mycelial.services.recovery_collection import COLLECTION_RELAY_BYTES
from tools.network_fixture import NetworkFixture
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_quota_fixture import release_quota_terminal, wait_for_quota_rollback
from tools.restore_drill_fixture import RestoreDrillDatabase
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_QUOTA_ACCOUNTING_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed API or SDK, TLS PostgreSQL and independent custody",
    ),
]


def _start_accounting_custodian(
    journal: RecoveryJournalFixture, *, collect_originals: bool = False
) -> None:
    registry = journal.read_registry()
    registry["registryRevision"] += 1
    scopes = ["accounting", "deletion"] if collect_originals else ["accounting"]
    for source in registry["authorities"][0]["sources"]:
        source["scopes"] = scopes if source["role"] == "producer" else [*scopes, "fencing"]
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


def _collection_quota_snapshot(engine: Engine, content: UUID) -> dict[str, Any]:
    """Observe the owning SQL records without using source credentials to inspect custody."""
    with engine.begin() as connection:
        return dict(
            connection.execute(
                text("""
                    SELECT control_bytes-proof_replay_bytes AS control_bytes,payload_bytes,
                        EXISTS(SELECT FROM control.origin_contents WHERE artifact_id=:id)
                            AS registered,
                        EXISTS(SELECT FROM control.retained_contents WHERE content_id=:id)
                            AS retained,
                        (SELECT octet_length(data)+control.retention_json_bytes(metadata)
                            FROM payload.origin_contents WHERE artifact_id=:id) AS stored_bytes,
                        (SELECT terminal_receipt IS NOT NULL FROM control.recovery_collection_outbox
                            WHERE content_id=:id) AS collection_published,
                        (SELECT count(*) FROM control.recovery_accounting_changes) AS quota_relays,
                        (SELECT count(*) FROM control.recovery_accounting_changes
                            WHERE terminal_receipt IS NOT NULL) AS published_quota_relays
                    FROM control.storage_usage WHERE singleton
                """),
                {"id": content},
            )
            .mappings()
            .one()
        )


def test_original_collection_rollback_reuses_signed_quota_intent() -> None:
    """Register through the owner SDK across source crashes at both custody boundaries."""
    journal = RecoveryJournalFixture.start()
    source = operator = None
    try:
        _start_accounting_custodian(journal, collect_originals=True)
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, content, principal = uuid4(), uuid4(), UUID(int=301)
        settings, migrator = source.provision(
            "collection_quota", owner=owner.int, agent=UUID(journal.authority_id).int
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            connection.execute(
                text("""
                    UPDATE control.principals SET scopes=array_cat(scopes,
                        ARRAY['owner:artifact:manage','owner:policy:manage']) WHERE principal_id=:id
                """),
                {"id": principal},
            )
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="collection-quota")
        identity = {"principalId": str(principal), "captureAccounting": True}
        request: dict[str, Any] = identity | {
            "operation": "register",
            "contentId": str(content),
            "privateValue": "collection-quota-private-" + uuid4().hex,
            "classification": "collection-quota-classification-" + uuid4().hex,
            "contentClass": "input",
            "allowControl": True,
        }
        with source_profile(journal, settings) as volume:
            setup = collection_call(
                journal, volume, identity | {"operation": "setup", "policy": policy}
            )
            assert "policyRef" in setup, setup
            request["deleteBy"] = (datetime.now(UTC) + timedelta(minutes=5)).isoformat()
            # Enrollment runs in its own transaction. Isolate the content charge after enrollment.
            enrolled = collection_call(journal, volume, request | {"contentId": str(uuid4())})
            assert enrolled.get("readable") is True, enrolled
            baseline = _collection_quota_snapshot(operator, content)
            initial = read_record_page(journal, after_sequence=0, limit=64)
            assert "records" in initial, initial
            start = initial["records"][-1]["record"]["sequence"]

            crashed = collection_call(
                journal, volume, request | {"interruptAfterAccountingIntent": "storage_adjustment"}
            )
            assert crashed == {"interruptedAfterAccountingIntent": True}
            assert _collection_quota_snapshot(operator, content) == baseline
            pending = read_record_page(journal, after_sequence=start, limit=64)
            assert "records" in pending, pending
            collection_intent, quota_intent = pending["records"]
            collection_record, quota_record = collection_intent["record"], quota_intent["record"]
            assert collection_record["phase"] == quota_record["phase"] == "intent"
            collection_plan = collection_record["data"]["collectionPlan"]
            assert collection_plan["contentId"] == str(content)
            plan = quota_record["data"]["plan"]
            assert plan["operation"] == "storage_adjustment"
            assert plan["subjectId"] == settings.instance_id
            assert plan["ownerOperationId"] == collection_record["transactionId"]
            assert plan["requestSha256"] == collection_record["data"]["requestBindingSha256"]

            terminal_fault = {
                "interruptBeforeTerminal": True,
                "interruptAccountingOperation": "storage_adjustment",
            }
            crashed_after_sql = collection_call(journal, volume, request | terminal_fault)
            assert crashed_after_sql == {"interruptedBeforeTerminal": True}
            held = _collection_quota_snapshot(operator, content)
            assert held["registered"] and held["retained"] and held["stored_bytes"] > 0
            assert held["collection_published"] is False
            assert held["quota_relays"] == baseline["quota_relays"] + 1
            assert held["published_quota_relays"] == baseline["published_quota_relays"]
            denied = collection_call(journal, volume, request | {"operation": "read"})
            assert denied == {"error": "journal_capture_pending", "status": 503}
            assert collection_call(journal, volume, request | terminal_fault) == crashed_after_sql
            assert _collection_quota_snapshot(operator, content) == held
            assert read_record_page(journal, after_sequence=start, limit=64) == pending

            retried = collection_call(journal, volume, request)
            assert retried.get("readable") is True, retried
            assert retried["retention"]["collectedAt"] == collection_plan["collectedAt"]
            assert retried["retention"]["deleteBy"] == collection_plan["effectiveDeleteBy"]
            published = _collection_quota_snapshot(operator, content)
            assert published == held | {
                "collection_published": True,
                "published_quota_relays": held["quota_relays"],
            }
            assert collection_call(journal, volume, request) == retried
            assert _collection_quota_snapshot(operator, content) == published

            complete = read_record_page(journal, after_sequence=start, limit=64)
            assert "records" in complete, complete
            assert complete["records"][:2] == pending["records"]
            quota_terminal, collection_terminal = (row["record"] for row in complete["records"][2:])
            assert quota_terminal["phase"] == collection_terminal["phase"] == "commit"
            assert quota_terminal["transactionId"] == quota_record["transactionId"]
            assert collection_terminal["transactionId"] == collection_record["transactionId"]
            completion = quota_terminal["data"]
            assert completion["intentHash"] == quota_intent["recordHash"]
            assert completion["plan"] == plan
            before, after = plan["before"], completion["after"]
            assert (before["controlBytes"], before["payloadBytes"]) == (
                baseline["control_bytes"],
                baseline["payload_bytes"],
            )
            assert (after["controlBytes"], after["payloadBytes"]) == (
                published["control_bytes"],
                published["payload_bytes"],
            )
            # The SQL retention trigger adds 3072 bytes for the retained-content row.
            assert (
                after["controlCharged"]
                == ORIGIN_BYTES + COLLECTION_RELAY_BYTES + RELAY_BYTES + 3072
            )
            assert after["payloadCharged"] == published["stored_bytes"]
            assert after["controlReleased"] == after["payloadReleased"] == 0
            assert request["privateValue"] not in json.dumps(complete)
            assert request["classification"] not in json.dumps(complete)
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
