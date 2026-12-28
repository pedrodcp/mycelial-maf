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

from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.origins import ORIGIN_BYTES
from mycelial.services.recovery_accounting_changes import RELAY_BYTES
from mycelial.services.recovery_collection import COLLECTION_RELAY_BYTES
from tests.test_decisions import installed
from tools.network_fixture import NetworkFixture
from tools.recovery_capture_fixture import run_captured_source_sdk, source_profile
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
                # The fixture obtains a new DPoP proof for both this retry and the exact replay.
                acknowledged = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert acknowledged.status_code == 202, acknowledged.text
                assert acknowledged.json()["state"] == "requested"
                committed, retry_replay_bytes = _quota_snapshot(engine, principal)
                assert retry_replay_bytes > crash_replay_bytes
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


def test_next_change_closes_an_interrupted_reservation_and_the_retry_charges_once() -> None:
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
            "apiBaseUri": "https://private-interrupted.example.test/",
        }
        contender = request | {
            "commandId": str(uuid4()),
            "agentId": fixture.second_agent_id,
            "principalId": fixture.second_principal_id,
            "apiBaseUri": "https://private-contender.example.test/",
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
            baseline, _ = _quota_snapshot(engine, principal)
            with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=15) as http:
                with pytest.raises(httpx2.TransportError):
                    fixture.agent_request(http, settings, "POST", "enrollment", request)
                wait_for_quota_rollback(fixture, container)
                assert _quota_snapshot(engine, principal)[0] == baseline
                initial = read_restore_prefix(journal)["records"]
                assert [item["record"]["phase"] for item in initial[1:]] == ["intent"] * 2

                start_service(fixture, settings, image, accounting_journal=journal)
                accepted = fixture.agent_request(
                    http, settings, "POST", "enrollment", contender, second=True
                )
                assert accepted.status_code == 202, accepted.text
                other, _ = _quota_snapshot(engine, principal)
                # The closed reservation adds no relay and no charge of its publisher.
                assert (other["memberships"], other["relays"], other["publishers"]) == (1, 2, 1)
                one_charge = other["durable_control_bytes"] - baseline["durable_control_bytes"]

                acknowledged = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert acknowledged.status_code == 202, acknowledged.text
                committed, _ = _quota_snapshot(engine, principal)
                assert committed["relays"] == committed["published_relays"] == 4
                charged = committed["durable_control_bytes"] - other["durable_control_bytes"]
                # The two requests differ only in the length of their text.
                assert abs(charged - one_charge) < 1024
                replay = fixture.agent_request(http, settings, "POST", "enrollment", request)
                assert replay.status_code == 202 and replay.json() == acknowledged.json()
                assert _quota_snapshot(engine, principal)[0] == committed
        finally:
            engine.dispose()

        records = read_restore_prefix(journal)["records"]
        assert records[: len(initial)] == initial
        interrupted = {item["record"]["transactionId"] for item in initial[1:]}
        terminals = {
            item["record"]["transactionId"]: item["record"]["data"]
            for item in records
            if item["record"]["phase"] == "commit"
        }
        # Two closed reservations, then two changes for each accepted request.
        assert len(terminals) == 6 and interrupted < set(terminals)
        owner = initial[1]["record"]["data"]["plan"]["ownerOperationId"]
        for transaction, data in terminals.items():
            before, after = data["plan"]["before"], data["after"]
            unchanged = all(before[key] == after[key] for key in ("controlBytes", "payloadBytes"))
            assert unchanged == (transaction in interrupted)
        assert [data["plan"]["ownerOperationId"] for data in terminals.values()].count(owner) == 4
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


_POLICY_DECISION_SDK = """
import json,os,sys
from datetime import datetime
from pathlib import Path
from uuid import UUID,uuid4
import rfc8785
from sqlalchemy import text
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference
from mycelial.services.database import DatabasePools
from mycelial.services.decisions import DecisionStore
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_journal import JournalClient
from mycelial.services.recovery_quota_accounting import QuotaCaptureTransaction
from mycelial.services.settings import ServiceSettings,ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.worker_catalog import WorkerCatalog

# Use the disposable container's bounded tmpfs for the genuine worker.
os.environ['TMPDIR']='/dev/shm'
value=json.load(sys.stdin)
settings=ServiceSettings.model_validate(json.loads(Path('/source/settings.json').read_text()))
if not value.get('setup'):
    settings=settings.model_copy(update={'recovery_accounting_journal_profile':
        '/producer/profile.json'})
pools=DatabasePools(settings.database,settings.kind)
policy=PolicyStore(ControlStore(pools,settings))
catalog=WorkerCatalog('/source/catalog.json')
def guard(connection,context):
    if context!=value['context']:
        raise ServiceFault('job_authority_unavailable',403)
def jobs():
    with pools.control.begin() as connection:
        return connection.execute(text('SELECT count(*) FROM control.decision_jobs')).scalar_one()
try:
    if value.get('setup'):
        identity=AuthenticatedIdentity(UUID(value['principalId']),UUID(settings.instance_id),
            'harness','fresh')
        definitions=[('custom_handler',handler.registration)
            for handler in catalog.decisions.values()]
        for kind,body in [*definitions,('policy',value['setup'])]:
            policy.register(identity,rfc8785.dumps({'commandId':str(uuid4()),'kind':kind,'body':body}))
            policy.change(identity,rfc8785.dumps({'commandId':str(uuid4()),'expectedRevision':0,
                'kind':kind,'definitionRef':definition_reference(body),'command':'activate'}))
        print(json.dumps({'ready':True}))
    else:
        interrupted=None
        if value.get('fault'):
            target=jobs()+value['faultCheck']
            save=QuotaCaptureTransaction.save
            def interrupt(quota,connection):
                global interrupted
                keys,gap=save(quota,connection)
                if (keys and not gap and interrupted is None and connection.execute(
                    text('SELECT count(*) FROM control.decision_jobs')).scalar_one()==target):
                    interrupted=connection.execute(text("SELECT intent_receipt->>'transactionId' "
                        'FROM control.recovery_accounting_changes WHERE change_id=:key'),
                        {'key':keys[0]}).scalar_one()
                    if value['fault']=='crash':
                        print(json.dumps({'interruptedBeforeCommit':interrupted}),flush=True)
                        os._exit(8)
                    raise ServiceFault('journal_unavailable')
                return keys,gap
            QuotaCaptureTransaction.save=interrupt
        runtime=DecisionStore(policy,catalog,guard)
        def evaluate():
            return runtime.evaluate_policy('share.input',{'/data/classification':'internal'},
                value['context'],datetime.fromisoformat(value['deadline'])).effect
        result=evaluate()
        if value.get('fault')=='rollback':
            assert interrupted is not None
            with JournalClient(Path('/producer/profile.json')) as client:
                pending=client.read_transaction(interrupted)
            before_retry=jobs()
            retry=evaluate()
            repeat=evaluate()
            print(json.dumps({'effect':result,'pendingState':pending.state,
                'pendingTransaction':pending.intentReceipt.transactionId,
                'jobsBeforeRetry':before_retry,'retry':retry,'repeat':repeat}))
        else:
            print(json.dumps({'effect':result}))
finally:
    pools.close()
"""


def test_policy_check_rollback_preserves_decision_invocation(tmp_path: Path) -> None:
    """Recover the second check while keeping the finished first invocation spent."""
    journal = RecoveryJournalFixture.start()
    source = operator = None
    try:
        _start_accounting_custodian(journal)
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal = uuid4(), uuid4()
        settings, migrator = source.provision(
            "decision_quota", owner=owner.int, agent=UUID(journal.authority_id).int
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            connection.execute(
                text("""
                    UPDATE control.principals SET principal_id=:id,
                        scopes=array_append(scopes,'owner:policy:manage') WHERE principal_id=:old
                """),
                {"id": principal, "old": UUID(int=301)},
            )
        handlers: list[dict[str, Any]] = []
        files = {}
        for index in range(2):
            worker = installed(
                tmp_path, "policy_check", "{'effect':'allow','reasonCode':'checked'}"
            )
            registration = dict(worker.registration)
            previous = registration["handlerRef"]
            registration["handlerRef"] = previous | {"name": f"quota-policy-check-{index}"}
            registration["handlerRef"] = definition_reference(registration)
            filename = f"check-{index}.py"
            files[filename] = worker.process.content().decode()
            handlers.append(
                {"registration": registration, "script": f"/source/{filename}", "adapters": []}
            )
        files["catalog.json"] = json.dumps({"version": 1, "handlers": handlers})
        body = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        body.update(
            ownerId=str(owner),
            agentId=settings.instance_id,
            name="decision-quota",
            customChecks=[handler["registration"]["handlerRef"] for handler in handlers],
        )
        body["rules"][1]["effect"] = "allow"
        with source_profile(
            journal,
            settings,
            additional_files=files,
        ) as volume:
            result = run_captured_source_sdk(
                journal,
                volume,
                _POLICY_DECISION_SDK,
                content=json.dumps({"principalId": str(principal), "setup": body}),
            )
            assert result == {"ready": True}

            def evaluate(
                complete_by: datetime, *, fault: str | None = None, fault_check: int = 1
            ) -> dict[str, Any]:
                return run_captured_source_sdk(
                    journal,
                    volume,
                    _POLICY_DECISION_SDK,
                    content=json.dumps(
                        {
                            "context": context,
                            "deadline": complete_by.isoformat(),
                            "fault": fault,
                            "faultCheck": fault_check,
                        }
                    ),
                )

            def quota_and_jobs() -> tuple[int, int, int]:
                assert operator is not None
                with operator.begin() as connection:
                    row = connection.execute(
                        text("""
                            SELECT control_bytes,
                                (SELECT count(*) FROM control.decision_jobs),
                                (SELECT count(*) FROM control.decision_jobs
                                    WHERE outcome='valid' AND NOT occupied)
                            FROM control.storage_usage WHERE singleton
                        """)
                    ).one()
                    return row[0], row[1], row[2]

            context = {
                "kind": "goal",
                "goalRef": {"agentId": settings.instance_id, "goalId": str(uuid4())},
            }
            complete_by = datetime.now(UTC) + timedelta(minutes=3)
            baseline, jobs, completed = quota_and_jobs()
            assert (jobs, completed) == (0, 0)
            charge = 32768 + RELAY_BYTES
            first_crash = evaluate(complete_by, fault="crash")
            assert quota_and_jobs() == (baseline, 0, 0)
            [first_intent] = read_record_page(journal, after_sequence=1, limit=64)["records"]
            assert first_crash == {
                "interruptedBeforeCommit": first_intent["record"]["transactionId"]
            }
            assert evaluate(complete_by) == {"effect": "allow"}
            assert quota_and_jobs() == (baseline + 2 * charge, 2, 2)
            restored = read_record_page(journal, after_sequence=1, limit=64)["records"]
            assert restored[0] == first_intent
            assert [row["record"]["phase"] for row in restored] == ["intent", "commit"] * 2

            next_deadline = complete_by + timedelta(seconds=1)
            transient = evaluate(next_deadline, fault="rollback", fault_check=2)
            assert quota_and_jobs() == (baseline + 4 * charge, 4, 4)
            signed = read_record_page(journal, after_sequence=1, limit=64)["records"]
            assert signed[:4] == restored
            assert [row["record"]["phase"] for row in signed[4:]] == ["intent", "commit"] * 2
            intent, terminal = signed[-2:]
            assert transient == {
                "effect": "deny",
                "jobsBeforeRetry": 3,
                "pendingState": "pending",
                "pendingTransaction": intent["record"]["transactionId"],
                "retry": "allow",
                "repeat": "allow",
            }
            assert terminal["record"]["transactionId"] == intent["record"]["transactionId"]
            assert terminal["record"]["data"]["intentHash"] == intent["recordHash"]
            assert terminal["record"]["data"]["after"]["controlCharged"] == charge

            lost_deadline = complete_by + timedelta(seconds=2)
            loss = evaluate(lost_deadline, fault="crash", fault_check=2)
            assert quota_and_jobs() == (baseline + 5 * charge, 5, 5)
            pending = read_record_page(journal, after_sequence=1, limit=64)["records"]
            assert pending[:8] == signed
            assert [row["record"]["phase"] for row in pending[8:]] == ["intent", "commit", "intent"]
            assert loss == {"interruptedBeforeCommit": pending[-1]["record"]["transactionId"]}
            assert evaluate(lost_deadline) == {"effect": "deny"}
            assert quota_and_jobs() == (baseline + 5 * charge, 5, 5)
            assert read_record_page(journal, after_sequence=1, limit=64)["records"] == pending
            # A new decision runs both checks. It first closes the lost reservation.
            assert evaluate(lost_deadline + timedelta(seconds=1)) == {"effect": "allow"}
            assert quota_and_jobs() == (baseline + 7 * charge, 7, 7)
            final = read_record_page(journal, after_sequence=1, limit=64)["records"]
            assert final[: len(pending)] == pending
            closing, *fresh = final[len(pending) :]
            assert closing["record"]["transactionId"] == pending[-1]["record"]["transactionId"]
            data = closing["record"]["data"]
            assert data["after"]["controlBytes"] == data["plan"]["before"]["controlBytes"]
            assert [row["record"]["phase"] for row in fresh] == ["intent", "commit"] * 2
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
