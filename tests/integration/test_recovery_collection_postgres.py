"""Preserve original collection plans across source-process loss before SQL commit.

Trusted fixture identities exercise public SDK and real TLS PostgreSQL scope
checks, not production OIDC/token/JWKS authentication.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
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
from tools.recovery_collection_fixture import collection_actor, collection_call
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_COLLECTION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed collection SDK, TLS PG and distinct-UID custody",
    ),
]


def test_first_collection_plan_survives_crash_before_sql_commit_and_retry() -> None:
    """One independent first plan governs both crashed and successful registrations."""
    journal = RecoveryJournalFixture.start()
    source = None
    operator = None
    gate = None
    gate_key = 73203102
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
            "capture_collection",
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
                CREATE FUNCTION control.collection_commit_gate() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                    PERFORM pg_advisory_xact_lock(73203102);
                    RETURN NEW;
                END $$;
                CREATE TRIGGER collection_commit_fault AFTER INSERT ON payload.origin_contents
                    FOR EACH ROW EXECUTE FUNCTION control.collection_commit_gate();
            """)
            )
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="first-collection")
        with source_profile(journal, settings) as volume:
            setup = collection_call(
                journal,
                volume,
                {
                    "operation": "setup",
                    "principalId": str(principal),
                    "policy": policy,
                },
            )
            assert "error" not in setup
            with operator.begin() as connection:
                before_bytes = connection.execute(
                    text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                ).scalar_one()
            # This absolute owner bound is created ONCE and reused verbatim.
            requested_deadline = datetime.now(UTC) + timedelta(seconds=60)
            request: dict[str, Any] = {
                "operation": "register",
                "principalId": str(principal),
                "contentId": str(content),
                "privateValue": "collection-private-value-" + uuid4().hex,
                "classification": "private-classification-" + uuid4().hex,
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": requested_deadline.isoformat(),
            }
            gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
            with collection_actor(journal, volume, {**request, "gated": True}) as actor:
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
                        assert actor.process.poll() is None, "source exited before its SQL gate"
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach its precommit SQL gate"
                    signed = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    intents = [
                        entry["record"]
                        for entry in signed
                        if entry["record"]["phase"] == "intent"
                        and entry["record"]["entities"]
                        == [{"family": "registered_content", "id": str(content)}]
                        and "collectionPlan" in entry["record"]["data"]
                    ]
                    assert len(intents) == 1, "missing unique independently durable collection plan"
                    intent = intents[0]
                    assert intent["scopes"] == ["deletion"]
                    plan = intent["data"]["collectionPlan"]
                    assert plan["contentId"] == str(content)
                    assert plan["contentClass"] == "input"
                    assert (
                        plan["contentSha256"]
                        == hashlib.sha256(request["privateValue"].encode()).hexdigest()
                    )
                    assert (
                        plan["classificationSha256"]
                        == hashlib.sha256(request["classification"].encode()).hexdigest()
                    )
                    assert plan["policyRef"] == setup["policyRef"]
                    collected = datetime.fromisoformat(plan["collectedAt"])
                    assert collected < datetime.fromisoformat(plan["originalDeleteBy"])
                    assert datetime.fromisoformat(plan["originalDeleteBy"]) == requested_deadline
                    assert datetime.fromisoformat(plan["effectiveDeleteBy"]) <= requested_deadline
                    assert request["privateValue"] not in json.dumps(signed)
                    assert request["classification"] not in json.dumps(signed)
                    transaction = intent["transactionId"]
                    pending = journal.sdk("transaction", role="reader", transactionId=transaction)
                    assert pending["state"] == "pending"
                    assert pending["collectionPlan"] == plan
                    assert pending["terminalReceipt"] is None
                finally:
                    # Kill before unlock: this process cannot subsequently issue COMMIT.
                    actor.kill()
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                with operator.begin() as connection:
                    absent = connection.execute(
                        text(
                            "SELECT NOT EXISTS(SELECT 1 FROM control.origin_contents "
                            "WHERE artifact_id=:id) "
                            "AND NOT EXISTS(SELECT 1 FROM payload.origin_contents "
                            "WHERE artifact_id=:id) "
                            "AND NOT EXISTS(SELECT 1 FROM control.retained_contents "
                            "WHERE content_id=:id),"
                            "NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=:pid)"
                        ),
                        {"id": content, "pid": blocked},
                    ).one()
                if absent == (True, True):
                    break
                time.sleep(0.02)
            assert absent == (True, True), "source SQL rollback was not observed"
            assert journal.sdk("transaction", role="reader", transactionId=transaction) == pending
            # A crashed first attempt does not permit a different stable input
            # or omission of the enrolled recovery producer on the next process.
            changed = collection_call(
                journal,
                volume,
                {**request, "classification": request["classification"] + "-changed"},
            )
            assert changed == {"error": "journal_conflict", "status": 409}
            omitted = collection_call(journal, volume, {**request, "omitProfile": True})
            assert omitted == {"error": "journal_profile_required", "status": 503}
            assert journal.sdk("transaction", role="reader", transactionId=transaction) == pending
            with operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                    ).scalar_one()
                    == before_bytes
                )
            retried = collection_call(journal, volume, request)
            assert retried["readable"] is True
            assert datetime.fromisoformat(retried["retention"]["collectedAt"]) == collected
            assert datetime.fromisoformat(
                retried["retention"]["deleteBy"]
            ) == datetime.fromisoformat(plan["effectiveDeleteBy"])
            assert retried["originRef"]["artifactId"] == str(content)
            assert retried["originRef"]["sha256"] == plan["contentSha256"]
            committed = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert committed["state"] == "committed"
            assert committed["collectionPlan"] == plan
            assert committed["intentReceipt"] == pending["intentReceipt"]
            assert committed["terminalReceipt"]["bindingSha256"] == intent["bindingSha256"]
            with operator.begin() as connection:
                retained = (
                    connection.execute(
                        text(
                            "SELECT r.collected_at,r.delete_by,o.metadata_sha256,p.metadata,p.data "
                            "FROM control.retained_contents r JOIN control.origin_contents o "
                            "ON o.artifact_id=r.content_id JOIN payload.origin_contents p "
                            "ON p.artifact_id=r.content_id WHERE r.content_id=:id"
                        ),
                        {"id": content},
                    )
                    .mappings()
                    .one()
                )
                final_bytes = connection.execute(
                    text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                ).scalar_one()
            assert retained["collected_at"] == collected
            assert retained["metadata_sha256"] == plan["metadataSha256"]
            assert (
                hashlib.sha256(rfc8785.dumps(retained["metadata"])).hexdigest()
                == plan["metadataSha256"]
            )
            assert retained["delete_by"] == datetime.fromisoformat(plan["effectiveDeleteBy"])
            assert final_bytes == before_bytes + len(retained["data"]) + len(
                rfc8785.dumps(retained["metadata"])
            )
            final_records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            matching = [
                entry["record"]
                for entry in final_records
                if entry["record"]["transactionId"] == transaction
            ]
            assert [record["phase"] for record in matching] == ["intent", "commit"]
            assert matching[0] == intent
            assert matching[1]["bindingSha256"] == intent["bindingSha256"]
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


@pytest.mark.parametrize("family", ["original", "derived"])
def test_unpublished_content_cannot_be_read_using_an_unsigned_local_marker(family: str) -> None:
    """A real source death and malformed local progress cannot stand in for custody."""
    journal = RecoveryJournalFixture.start()
    source = None
    operator = None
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
            "collection_receipt",
            owner=owner.int,
            agent=UUID(journal.authority_id).int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET principal_id=:id,"
                    "scopes=array_append(array_append(scopes,'owner:artifact:manage'),"
                    "'owner:policy:manage') WHERE principal_id=:old"
                ),
                {"id": principal, "old": UUID(int=301)},
            )
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="receipt-collection")
        with source_profile(journal, settings) as volume:
            setup = collection_call(
                journal,
                volume,
                {"operation": "setup", "principalId": str(principal), "policy": policy},
            )
            assert "error" not in setup, setup
            request = {
                "operation": "register",
                "principalId": str(principal),
                "contentId": str(content),
                "privateValue": "private-" + uuid4().hex,
                "classification": "restricted",
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": (datetime.now(UTC) + timedelta(minutes=3)).isoformat(),
            }
            if family == "derived":
                parent = uuid4()
                assert (
                    collection_call(journal, volume, {**request, "contentId": str(parent)})[
                        "readable"
                    ]
                    is True
                )
                request.update(operation="register_derived", sources=[str(parent)])
            assert collection_call(
                journal, volume, {**request, "interruptBeforeTerminal": True}
            ) == {"interruptedBeforeTerminal": True}
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            intents = [
                r["record"]
                for r in records
                if r["record"]["phase"] == "intent"
                and r["record"]["entities"]
                == [{"family": "registered_content", "id": str(content)}]
            ]
            assert len(intents) == 1
            transaction = intents[0]["transactionId"]
            pending = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert pending["state"] == "pending" and pending["terminalReceipt"] is None
            read = {**request, "operation": "read"}
            assert collection_call(journal, volume, read) == {
                "error": "journal_capture_pending",
                "status": 503,
            }
            assert collection_call(
                journal,
                volume,
                {
                    **request,
                    "operation": (
                        "corruptDerivedPublicationMarker"
                        if family == "derived"
                        else "corruptPublicationMarker"
                    ),
                },
            ) == {"corrupted": True}
            assert collection_call(journal, volume, read) == {
                "error": "journal_identity_mismatch",
                "status": 403,
            }, "unsigned local collection progress permitted payload access"
            assert journal.sdk("transaction", role="reader", transactionId=transaction) == pending
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()
