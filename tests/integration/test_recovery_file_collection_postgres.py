"""Retain first file clocks before staging admission and any service-owned copy.

The established trusted owner SDK identity exercises real source roles/scope
checks. This component tracer does not qualify production OIDC authentication,
encrypted-volume provisioning, power-loss durability or reference-host recovery.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import re
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_call
from tools.recovery_file_collection_fixture import (
    file_collection_actor,
    file_collection_actor_result,
    file_collection_call,
    file_collection_entries,
    file_collection_volume,
)
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import (
    prepaid_removals,
    read_record_page,
    read_restore_prefix,
)
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A72", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_FILE_COLLECTION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed file SDK, private source volume, TLS PG and independent custody",
    ),
]


def test_file_first_plan_survives_kill_before_staging_sql_commit_and_copy() -> None:
    """One first plan survives actual source rollback, then governs a readable durable file."""
    journal = RecoveryJournalFixture.start()
    source = None
    operator = None
    gate = None
    gate_key = 73203105
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal, content = uuid4(), uuid4(), uuid4()
        settings, migrator = source.provision(
            "capture_file_collection",
            owner=owner.int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 3, control=False)
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET principal_id=:id,"
                    "scopes=array_append(array_append(scopes,'owner:artifact:manage'),"
                    "'owner:policy:manage') WHERE principal_id=:old"
                ),
                {"id": principal, "old": UUID(int=301)},
            )
            connection.execute(
                text("""
                CREATE FUNCTION control.file_collection_commit_gate() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                    PERFORM pg_advisory_xact_lock(73203105);
                    RETURN NEW;
                END $$;
                CREATE TRIGGER file_collection_commit_fault AFTER INSERT ON payload.artifacts
                    FOR EACH ROW EXECUTE FUNCTION control.file_collection_commit_gate();
            """)
            )
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(
            ownerId=str(owner), agentId=settings.instance_id, name="file-first-collection"
        )
        with (
            source_profile(journal, settings) as source_volume,
            file_collection_volume(journal) as file_volume,
        ):
            setup = collection_call(
                journal,
                source_volume,
                {
                    "operation": "setup",
                    "principalId": str(principal),
                    "policy": policy,
                },
            )
            assert "error" not in setup
            required_deadline = datetime.now(UTC) + timedelta(seconds=90)
            marker = "file-private-" + uuid4().hex
            request: dict[str, Any] = {
                "principalId": str(principal),
                "contentId": str(content),
                "privateValue": marker + "\x00opaque",
                "repeat": 2048,
                "classification": "file-private-class-" + uuid4().hex,
                "contentClass": "input",
                "allowControl": True,
                "mediaType": "application/octet-stream",
                "context": {
                    "kind": "goal",
                    "goalRef": {
                        "agentId": settings.instance_id,
                        "goalId": str(uuid4()),
                    },
                },
                "deleteBy": required_deadline.isoformat(),
            }
            data = request["privateValue"].encode() * request["repeat"]
            digest = hashlib.sha256(data).hexdigest()
            gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
            with file_collection_actor(
                journal, source_volume, file_volume, {**request, "gated": True}
            ) as actor:
                try:
                    deadline = time.monotonic() + 10
                    blocked = None
                    while time.monotonic() < deadline:
                        with operator.begin() as connection:
                            blocked = connection.execute(
                                text(
                                    "SELECT a.pid FROM pg_locks l "
                                    "JOIN pg_stat_activity a ON a.pid=l.pid "
                                    "WHERE l.locktype='advisory' AND l.objid=:key "
                                    "AND NOT l.granted AND a.usename=:role"
                                ),
                                {"key": gate_key, "role": settings.database.role},
                            ).scalar_one_or_none()
                        if blocked is not None:
                            break
                        assert actor.process.poll() is None, (
                            "source exited before its file SQL gate"
                        )
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach precommit file SQL gate"
                    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    intents = [
                        entry["record"]
                        for entry in records
                        if entry["record"]["phase"] == "intent"
                        and entry["record"]["data"].get("kind") == "file_collection_planned"
                        and entry["record"]["entities"]
                        == [{"family": "registered_content", "id": str(content)}]
                    ]
                    # The first new-feature failure occurs after genuine source
                    # admission reaches SQL, before any file or byte copy exists.
                    assert len(intents) == 1, "missing unique independently durable first file plan"
                    intent = intents[0]
                    plan = intent["data"]["collectionPlan"]
                    assert intent["scopes"] == ["deletion"]
                    assert plan["contentId"] == str(content) and plan["contentSha256"] == digest
                    assert plan["sizeBytes"] == len(data) and plan["contentClass"] == "input"
                    assert (
                        plan["classificationSha256"]
                        == hashlib.sha256(request["classification"].encode()).hexdigest()
                    )
                    assert (
                        plan["mediaTypeSha256"]
                        == hashlib.sha256(request["mediaType"].encode()).hexdigest()
                    )
                    assert (
                        plan["contextSha256"]
                        == hashlib.sha256(rfc8785.dumps(request["context"])).hexdigest()
                    )
                    assert plan["policyRef"] == setup["policyRef"] and plan["sourceIds"] == []
                    collected = datetime.fromisoformat(plan["collectedAt"])
                    assert (
                        collected
                        < datetime.fromisoformat(plan["originalDeleteBy"])
                        == required_deadline
                    )
                    assert datetime.fromisoformat(plan["effectiveDeleteBy"]) <= required_deadline
                    for field in ("metadataSha256", "manifestSha256", "artifactBindingSha256"):
                        assert re.fullmatch(r"[0-9a-f]{64}", plan[field])
                    serialized = json.dumps(records)
                    assert marker not in serialized and request["classification"] not in serialized
                    assert request["context"]["goalRef"]["goalId"] not in serialized
                    assert file_collection_entries(journal, file_volume) == []
                    transaction = intent["transactionId"]
                    pending = journal.sdk("transaction", role="reader", transactionId=transaction)
                    assert pending["state"] == "pending" and pending["terminalReceipt"] is None
                    assert pending["collectionPlan"] == plan
                    with operator.begin() as connection:
                        quota = tuple(
                            connection.execute(
                                text(
                                    "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                                    "WHERE singleton"
                                )
                            ).one()
                        )
                finally:
                    actor.kill()
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            deadline = time.monotonic() + 5
            rolled_back = None
            while time.monotonic() < deadline:
                with operator.begin() as connection:
                    rolled_back = tuple(
                        connection.execute(
                            text(
                                "SELECT NOT EXISTS(SELECT 1 FROM control.artifacts "
                                "WHERE artifact_id=:id),"
                                "NOT EXISTS(SELECT 1 FROM payload.artifacts WHERE artifact_id=:id),"
                                "NOT EXISTS(SELECT 1 FROM control.origin_contents "
                                "WHERE artifact_id=:id),"
                                "NOT EXISTS(SELECT 1 FROM control.retained_contents "
                                "WHERE content_id=:id),"
                                "NOT EXISTS(SELECT 1 FROM control.artifact_streams),"
                                "NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=:pid)"
                            ),
                            {"id": content, "pid": blocked},
                        ).one()
                    )
                if rolled_back == (True, True, True, True, True, True):
                    break
                time.sleep(0.02)
            assert rolled_back == (True, True, True, True, True, True), (
                "source staging rollback was not observed"
            )
            assert file_collection_entries(journal, file_volume) == []
            with operator.begin() as connection:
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
            assert journal.sdk("transaction", role="reader", transactionId=transaction) == pending
            completed = file_collection_call(journal, source_volume, file_volume, request)
            assert "error" not in completed
            assert completed["readable"] is True and completed["complete"] is True
            assert completed["sizeBytes"] == len(data) and completed["contentSha256"] == digest
            manifest = completed["manifest"]
            assert manifest["state"] == "available" and manifest["contentSha256"] == digest
            assert datetime.fromisoformat(manifest["retention"]["collectedAt"]) == collected
            assert datetime.fromisoformat(manifest["createdAt"]) == collected
            assert datetime.fromisoformat(
                manifest["retention"]["deleteBy"]
            ) == datetime.fromisoformat(plan["effectiveDeleteBy"])
            receiving_manifest = {**manifest, "state": "receiving"}
            receiving_manifest.pop("availableAt")
            assert (
                hashlib.sha256(rfc8785.dumps(receiving_manifest)).hexdigest()
                == plan["manifestSha256"]
            )
            assert (
                hashlib.sha256(rfc8785.dumps([receiving_manifest, True])).hexdigest()
                == plan["artifactBindingSha256"]
            )
            committed = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert committed["state"] == "committed" and committed["collectionPlan"] == plan
            assert committed["intentReceipt"] == pending["intentReceipt"]
            assert committed["terminalReceipt"]["bindingSha256"] == intent["bindingSha256"]
            with operator.begin() as connection:
                retained = (
                    connection.execute(
                        text(
                            "SELECT a.binding_sha256,a.reserved_bytes,a.state,p.origin_metadata,"
                            "o.metadata_sha256,r.collected_at,r.delete_by,r.source_ids "
                            "FROM control.artifacts a JOIN payload.artifacts p USING(artifact_id) "
                            "JOIN control.origin_contents o USING(artifact_id) "
                            "JOIN control.retained_contents r ON r.content_id=a.artifact_id "
                            "WHERE a.artifact_id=:id"
                        ),
                        {"id": content},
                    )
                    .mappings()
                    .one()
                )
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.artifact_streams")
                    ).scalar_one()
                    == 0
                )
            assert retained["binding_sha256"] == plan["artifactBindingSha256"]
            assert retained["state"] == "available" and retained["reserved_bytes"] == len(data)
            assert retained["metadata_sha256"] == plan["metadataSha256"]
            assert (
                hashlib.sha256(rfc8785.dumps(retained["origin_metadata"])).hexdigest()
                == plan["metadataSha256"]
            )
            assert retained["collected_at"] == collected and retained["source_ids"] == []
            assert retained["delete_by"] == datetime.fromisoformat(plan["effectiveDeleteBy"])
            entries = file_collection_entries(journal, file_volume)
            assert len(entries) == 1 and re.fullmatch(r"[0-9a-f]{32}\.blob", entries[0]["name"])
            assert entries[0]["regular"] is True and entries[0]["mode"] == 0o600
            assert entries[0]["size"] == len(data)
            final_records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            matching = [
                entry["record"]
                for entry in final_records
                if entry["record"]["transactionId"] == transaction
            ]
            assert [record["phase"] for record in matching] == ["intent", "commit"]
            assert matching[0] == intent
            replay = read_restore_prefix(journal)
            assert replay["records"] == final_records
            checkpoint = replay["checkpoint"]
            assert checkpoint["headSequence"] == len(final_records)
            assert checkpoint["headHash"] == final_records[-1]["recordHash"]
            # Each retained policy record holds one prepaid removal, and nothing else is open.
            prepaid = prepaid_removals(journal)
            assert prepaid and transaction not in prepaid
            assert checkpoint["unresolvedCount"] == len(prepaid)
            assert checkpoint["coverageScopes"] == []
            assert checkpoint["baselineHash"] is checkpoint["stateRoot"] is None
            serialized = json.dumps(final_records)
            assert marker not in serialized and request["classification"] not in serialized
            assert request["context"]["goalRef"]["goalId"] not in serialized
    finally:
        if gate is not None:
            try:
                gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            finally:
                gate.close()
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()


@pytest.mark.parametrize(
    "expire_before_retry,corrupt_marker",
    [(False, False), (True, False), (False, True)],
    ids=["live", "expired", "invalid-marker"],
)
def test_available_file_survives_custody_outage_and_publishes_retained_completion(
    expire_before_retry: bool,
    corrupt_marker: bool,
) -> None:
    """Custody failure preserves actual completion; expiry still removes actual bytes."""
    journal = RecoveryJournalFixture.start()
    source = None
    operator = None
    gate = None
    gate_key = 73203106
    try:
        registry = journal.read_registry()
        registry["registryRevision"] = 2
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal, content = uuid4(), uuid4(), uuid4()
        settings, migrator = source.provision(
            "capture_file_outage",
            owner=owner.int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 3, control=False)
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET principal_id=:id,"
                    "scopes=array_append(array_append(scopes,'owner:artifact:manage'),"
                    "'owner:policy:manage') WHERE principal_id=:old"
                ),
                {"id": principal, "old": UUID(int=301)},
            )
            connection.execute(
                text("""
                CREATE FUNCTION control.file_available_gate() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                    PERFORM pg_advisory_xact_lock(73203106);
                    RETURN NEW;
                END $$;
                CREATE TRIGGER file_available_fault AFTER UPDATE ON control.artifacts
                    FOR EACH ROW WHEN (NEW.state='available' AND OLD.state<>'available')
                    EXECUTE FUNCTION control.file_available_gate();
                """)
            )
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="file-outage")
        with (
            source_profile(journal, settings) as source_volume,
            file_collection_volume(journal) as file_volume,
        ):
            setup = collection_call(
                journal,
                source_volume,
                {"operation": "setup", "principalId": str(principal), "policy": policy},
            )
            assert "error" not in setup
            required_deadline = datetime.now(UTC) + timedelta(
                seconds=35 if expire_before_retry else 120
            )
            marker = "file-outage-private-" + uuid4().hex
            request: dict[str, Any] = {
                "principalId": str(principal),
                "contentId": str(content),
                "privateValue": marker + "\x00opaque",
                "repeat": 1024,
                "classification": "file-outage-class-" + uuid4().hex,
                "contentClass": "input",
                "allowControl": True,
                "mediaType": "application/octet-stream",
                "context": {
                    "kind": "goal",
                    "goalRef": {"agentId": settings.instance_id, "goalId": str(uuid4())},
                },
                "deleteBy": required_deadline.isoformat(),
            }
            data = request["privateValue"].encode() * request["repeat"]
            gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
            with file_collection_actor(
                journal, source_volume, file_volume, {**request, "gated": True}
            ) as actor:
                try:
                    deadline = time.monotonic() + 10
                    blocked = None
                    while time.monotonic() < deadline:
                        with operator.begin() as connection:
                            blocked = connection.execute(
                                text(
                                    "SELECT a.pid FROM pg_locks l "
                                    "JOIN pg_stat_activity a ON a.pid=l.pid "
                                    "WHERE l.locktype='advisory' AND l.objid=:key "
                                    "AND NOT l.granted AND a.usename=:role"
                                ),
                                {"key": gate_key, "role": settings.database.role},
                            ).scalar_one_or_none()
                        if blocked is not None:
                            break
                        assert actor.process.poll() is None, "source exited before availability SQL"
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach actual availability SQL gate"
                    # This gate is after file fsync, rename and directory fsync;
                    # it cannot be reached merely by reserving a receiving row.
                    entries = file_collection_entries(journal, file_volume)
                    assert len(entries) == 1
                    assert re.fullmatch(r"[0-9a-f]{32}\.blob", entries[0]["name"])
                    assert entries[0]["regular"] is True and entries[0]["mode"] == 0o600
                    assert entries[0]["size"] == len(data)
                    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    intents = [
                        entry["record"]
                        for entry in records
                        if entry["record"]["phase"] == "intent"
                        and entry["record"]["data"].get("kind") == "file_collection_planned"
                        and entry["record"]["data"]["collectionPlan"]["contentId"] == str(content)
                    ]
                    assert len(intents) == 1
                    intent = intents[0]
                    plan = intent["data"]["collectionPlan"]
                    journal.stop_custodian()
                finally:
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
                assert file_collection_actor_result(actor) == {
                    "error": "journal_unavailable",
                    "status": 503,
                }
            with operator.begin() as connection:
                retained = dict(
                    connection.execute(
                        text(
                            "SELECT a.state,a.reserved_bytes,a.delete_by,p.manifest,"
                            "o.collection_plan,o.intent_receipt,o.completion,o.terminal_receipt "
                            "FROM control.artifacts a JOIN payload.artifacts p USING(artifact_id) "
                            "JOIN control.recovery_file_collection_outbox o "
                            "ON o.content_id=a.artifact_id WHERE a.artifact_id=:id"
                        ),
                        {"id": content},
                    )
                    .mappings()
                    .one()
                )
                quota = tuple(
                    connection.execute(
                        text(
                            "SELECT control_bytes,payload_bytes FROM control.storage_usage "
                            "WHERE singleton"
                        )
                    ).one()
                )
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.artifact_streams")
                    ).scalar_one()
                    == 0
                )
            assert retained["state"] == "available" and retained["reserved_bytes"] == len(data)
            assert retained["collection_plan"] == plan
            completion = retained["completion"]
            assert completion is not None and retained["terminal_receipt"] is None
            assert completion["kind"] == "file_collection_available"
            assert completion["intentHash"] == retained["intent_receipt"]["recordHash"]
            assert completion["contentSha256"] == hashlib.sha256(data).hexdigest()
            assert completion["metadataSha256"] == plan["metadataSha256"]
            assert completion["artifactBindingSha256"] == plan["artifactBindingSha256"]
            assert (
                completion["manifestSha256"]
                == hashlib.sha256(rfc8785.dumps(retained["manifest"])).hexdigest()
            )
            assert retained["manifest"]["createdAt"] == plan["collectedAt"]
            assert retained["manifest"]["availableAt"] == completion["availableAt"]
            assert file_collection_entries(journal, file_volume) == entries
            for operation in ("manifest", "read"):
                assert file_collection_call(
                    journal, source_volume, file_volume, {**request, "operation": operation}
                ) == {"error": "journal_capture_pending", "status": 503}
            if corrupt_marker:
                assert file_collection_call(
                    journal,
                    source_volume,
                    file_volume,
                    {**request, "operation": "corruptPublicationMarker"},
                ) == {"corrupted": True}
                for operation in ("read", "manifest"):
                    denied = file_collection_call(
                        journal, source_volume, file_volume, {**request, "operation": operation}
                    )
                    assert denied == {"error": "journal_identity_mismatch", "status": 403}, (
                        "unsigned local progress permitted file use",
                        operation,
                        denied,
                    )
                journal.start_custodian()
                pending = journal.sdk(
                    "transaction", role="reader", transactionId=intent["transactionId"]
                )
                assert pending["state"] == "pending" and pending["terminalReceipt"] is None
                assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
                assert file_collection_entries(journal, file_volume) == entries
                with operator.begin() as connection:
                    assert (
                        connection.execute(
                            text("SELECT count(*) FROM control.artifact_streams")
                        ).scalar_one()
                        == 0
                    )
                return
            if expire_before_retry:
                deadline = time.monotonic() + 40
                expired = False
                while time.monotonic() < deadline:
                    with operator.begin() as connection:
                        expired = connection.execute(
                            text(
                                "SELECT clock_timestamp()>=delete_by FROM control.artifacts "
                                "WHERE artifact_id=:id"
                            ),
                            {"id": content},
                        ).scalar_one()
                    if expired:
                        break
                    time.sleep(0.1)
                assert expired, "actual PostgreSQL file deadline did not elapse"
                # Poll performs real local unlink/fsync and SQL finalization while
                # custody remains stopped. Pending evidence is reported afterwards.
                assert file_collection_call(
                    journal, source_volume, file_volume, {**request, "operation": "poll"}
                ) == {"error": "journal_capture_pending", "status": 503}
                assert file_collection_entries(journal, file_volume) == []
                with operator.begin() as connection:
                    removed = (
                        connection.execute(
                            text(
                                "SELECT kind,delete_by,removed_at FROM control.retention_removals "
                                "WHERE record_key=:id ORDER BY kind"
                            ),
                            {"id": str(content)},
                        )
                        .mappings()
                        .all()
                    )
                    assert [row["kind"] for row in removed] == ["artifact", "registered_content"]
                    assert all(row["removed_at"] >= row["delete_by"] for row in removed)
                    assert connection.execute(
                        text(
                            "SELECT NOT EXISTS(SELECT 1 FROM payload.artifacts "
                            "WHERE artifact_id=:id) "
                            "AND NOT EXISTS(SELECT 1 FROM payload.origin_contents "
                            "WHERE artifact_id=:id)"
                        ),
                        {"id": content},
                    ).scalar_one()
                    assert (
                        connection.execute(
                            text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                        ).scalar_one()
                        < quota[1]
                    )
                    pending_completion = connection.execute(
                        text(
                            "SELECT completion,terminal_receipt FROM "
                            "control.recovery_file_collection_outbox WHERE content_id=:id"
                        ),
                        {"id": content},
                    ).one()
                    assert tuple(pending_completion) == (completion, None)
            journal.start_custodian()
            retried = file_collection_call(journal, source_volume, file_volume, request)
            if expire_before_retry:
                assert retried == {"error": "content_expired", "status": 410}
                assert file_collection_entries(journal, file_volume) == []
            else:
                assert retried["readable"] is True and retried["complete"] is True
                assert retried["manifest"] == retained["manifest"]
                assert retried["sizeBytes"] == len(data)
                assert file_collection_entries(journal, file_volume) == entries
            with operator.begin() as connection:
                final = (
                    connection.execute(
                        text(
                            "SELECT a.state,a.reserved_bytes,o.collection_plan,o.intent_receipt,"
                            "o.completion,o.terminal_receipt FROM control.artifacts a "
                            "JOIN control.recovery_file_collection_outbox o "
                            "ON o.content_id=a.artifact_id "
                            "WHERE a.artifact_id=:id"
                        ),
                        {"id": content},
                    )
                    .mappings()
                    .one()
                )
                assert final["collection_plan"] == plan
                assert final["intent_receipt"] == retained["intent_receipt"]
                assert final["completion"] == completion and final["terminal_receipt"] is not None
                assert final["state"] == ("failed" if expire_before_retry else "available")
                assert final["reserved_bytes"] == (0 if expire_before_retry else len(data))
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.artifact_streams")
                    ).scalar_one()
                    == 0
                )
                if expire_before_retry:
                    assert connection.execute(
                        text(
                            "SELECT NOT EXISTS(SELECT 1 FROM payload.artifacts "
                            "WHERE artifact_id=:id) "
                            "AND NOT EXISTS(SELECT 1 FROM payload.origin_contents "
                            "WHERE artifact_id=:id)"
                        ),
                        {"id": content},
                    ).scalar_one()
                else:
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
            committed = journal.sdk(
                "transaction", role="reader", transactionId=intent["transactionId"]
            )
            assert committed["state"] == "committed" and committed["collectionPlan"] == plan
            assert committed["completion"] == completion
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            matching = [
                entry["record"]
                for entry in records
                if entry["record"]["transactionId"] == intent["transactionId"]
            ]
            assert [record["phase"] for record in matching] == ["intent", "commit"]
            assert matching[0] == intent and matching[1]["data"] == completion
            replay = read_restore_prefix(journal)
            assert replay["records"] == records
            checkpoint = replay["checkpoint"]
            assert checkpoint["headSequence"] == len(records)
            assert checkpoint["headHash"] == records[-1]["recordHash"]
            terminals = {
                entry["record"]["transactionId"]
                for entry in records
                if entry["record"]["phase"] == "commit"
            }
            pending_intents = [
                entry["record"]["data"]
                for entry in records
                if entry["record"]["phase"] == "intent"
                and entry["record"]["transactionId"] not in terminals
            ]
            # Policy setup reserves future removal of the definition and command results.
            assert [item["kind"] for item in pending_intents] == ["record_removal_planned"] * 3
            assert sorted(
                item["removalPlan"]["firstBoundPlan"]["recordRef"]["recordKind"]
                for item in pending_intents
            ) == ["command_result", "command_result", "configuration_body"]
            assert checkpoint["unresolvedCount"] == len(pending_intents)
            assert checkpoint["completeThrough"] == 1 and checkpoint["coverageScopes"] == []
            assert checkpoint["baselineHash"] is checkpoint["stateRoot"] is None
            serialized = json.dumps(records)
            assert marker not in serialized and request["classification"] not in serialized
            assert request["context"]["goalRef"]["goalId"] not in serialized
    finally:
        if gate is not None:
            try:
                gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            finally:
                gate.close()
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
