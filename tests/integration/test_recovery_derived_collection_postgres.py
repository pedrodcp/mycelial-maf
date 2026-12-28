"""Preserve a derived first collection and inherited bounds across a real SQL rollback."""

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
from tools.recovery_journal_records_fixture import (
    prepaid_removals,
    read_record_page,
    read_restore_prefix,
)
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A71", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_DERIVED_COLLECTION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed derived SDK, TLS PG and distinct-UID custody",
    ),
]


def test_derived_first_plan_survives_precommit_loss_and_preserves_source_expiry() -> None:
    """Two actual captured sources bound the same independently retained derived plan on retry."""
    journal = RecoveryJournalFixture.start()
    source = None
    operator = None
    gate = None
    gate_key = 73903111
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal, first_id, second_id, derived_id = (uuid4() for _ in range(5))
        settings, migrator = source.provision(
            "derived_collection",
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
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="derived-capture")
        classification = "derived-private-classification-" + uuid4().hex
        now = datetime.now(UTC)
        first_deadline, second_deadline = now + timedelta(minutes=5), now + timedelta(minutes=10)
        requested_deadline = now + timedelta(minutes=15)
        with source_profile(journal, settings) as volume:
            assert "error" not in collection_call(
                journal,
                volume,
                {"operation": "setup", "principalId": str(principal), "policy": policy},
            )
            originals = []
            private_values = []
            for artifact, deadline in ((first_id, first_deadline), (second_id, second_deadline)):
                value = "derived-source-private-" + uuid4().hex
                private_values.append(value)
                registered = collection_call(
                    journal,
                    volume,
                    {
                        "operation": "register",
                        "principalId": str(principal),
                        "contentId": str(artifact),
                        "privateValue": value,
                        "classification": classification,
                        "contentClass": "input",
                        "allowControl": True,
                        "deleteBy": deadline.isoformat(),
                    },
                )
                assert registered["readable"] is True
                originals.append(registered)
            inherited_deadline = min(
                datetime.fromisoformat(item["retention"]["deleteBy"]) for item in originals
            )
            assert inherited_deadline < requested_deadline
            request: dict[str, Any] = {
                "operation": "register_derived",
                "principalId": str(principal),
                "contentId": str(derived_id),
                "sources": [str(first_id), str(second_id)],
                "privateValue": "derived-output-private-" + uuid4().hex,
                "classification": classification,
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": requested_deadline.isoformat(),
            }
            with operator.begin() as connection:
                before_bytes = connection.execute(
                    text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                ).scalar_one()
                # Only the derived registration runs after this gate is installed.
                connection.execute(
                    text("""
                    CREATE FUNCTION control.derived_commit_gate() RETURNS trigger
                    LANGUAGE plpgsql AS $$ BEGIN
                        PERFORM pg_advisory_xact_lock(73903111);
                        RETURN NEW;
                    END $$;
                    CREATE TRIGGER derived_commit_fault AFTER INSERT ON payload.origin_contents
                        FOR EACH ROW EXECUTE FUNCTION control.derived_commit_gate();
                """)
                )
            gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
            with collection_actor(journal, volume, {**request, "gated": True}) as actor:
                try:
                    waiting_until = time.monotonic() + 10
                    blocked = None
                    while time.monotonic() < waiting_until:
                        with operator.begin() as connection:
                            blocked = connection.execute(
                                text(
                                    "SELECT a.pid FROM pg_locks l JOIN pg_stat_activity a "
                                    "ON a.pid=l.pid WHERE l.locktype='advisory' "
                                    "AND l.objid=:key AND NOT l.granted "
                                    "AND a.usename=:role"
                                ),
                                {"key": gate_key, "role": settings.database.role},
                            ).scalar_one_or_none()
                        if blocked is not None:
                            break
                        assert actor.process.poll() is None, "derived source exited before SQL gate"
                        time.sleep(0.02)
                    assert blocked is not None, "derived source never reached its precommit gate"
                    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
                    planned = [
                        entry
                        for entry in records
                        if entry["record"]["phase"] == "intent"
                        and entry["record"]["data"].get("kind") == "derived_collection_planned"
                        and entry["record"]["data"]["collectionPlan"]["contentId"]
                        == str(derived_id)
                    ]
                    assert len(planned) == 1, "missing independently durable derived first plan"
                    intent = planned[0]
                    plan = intent["record"]["data"]["collectionPlan"]
                    assert plan["sourceIds"] == sorted([str(first_id), str(second_id)])
                    assert (
                        plan["contentSha256"]
                        == hashlib.sha256(request["privateValue"].encode()).hexdigest()
                    )
                    assert (
                        plan["classificationSha256"]
                        == hashlib.sha256(classification.encode()).hexdigest()
                    )
                    collected = datetime.fromisoformat(plan["collectedAt"])
                    assert collected < inherited_deadline
                    assert datetime.fromisoformat(plan["effectiveDeleteBy"]) == inherited_deadline
                    for private in [*private_values, request["privateValue"], classification]:
                        assert private not in json.dumps(records)
                    transaction = intent["record"]["transactionId"]
                    pending = journal.sdk("transaction", role="reader", transactionId=transaction)
                    assert pending["state"] == "pending" and pending["terminalReceipt"] is None
                    assert pending["intentReceipt"]["recordHash"] == intent["recordHash"]
                finally:
                    # Kill exactly this actor before releasing its SQL gate.
                    actor.kill()
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            waiting_until = time.monotonic() + 5
            while time.monotonic() < waiting_until:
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
                        {"id": derived_id, "pid": blocked},
                    ).one()
                if absent == (True, True):
                    break
                time.sleep(0.02)
            assert absent == (True, True), "derived source rollback was not observed"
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
            assert datetime.fromisoformat(retried["retention"]["deleteBy"]) == inherited_deadline
            assert retried["retention"]["originRefs"] == [
                *(item["originRef"] for item in originals),
                retried["originRef"],
            ]
            with operator.begin() as connection:
                retained = (
                    connection.execute(
                        text(
                            "SELECT r.collected_at,r.delete_by,r.source_ids,"
                            "o.metadata_sha256,p.metadata "
                            "FROM control.retained_contents r JOIN control.origin_contents o "
                            "ON o.artifact_id=r.content_id JOIN payload.origin_contents p "
                            "ON p.artifact_id=r.content_id WHERE r.content_id=:id"
                        ),
                        {"id": derived_id},
                    )
                    .mappings()
                    .one()
                )
            assert retained["collected_at"] == collected
            assert retained["delete_by"] == inherited_deadline
            assert set(retained["source_ids"]) == {first_id, second_id}
            assert retained["metadata_sha256"] == plan["metadataSha256"]
            assert (
                hashlib.sha256(rfc8785.dumps(retained["metadata"])).hexdigest()
                == plan["metadataSha256"]
            )
            completed = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert completed["state"] == "committed"
            assert completed["intentReceipt"] == pending["intentReceipt"]
            assert completed["terminalReceipt"]["sequence"] > pending["intentReceipt"]["sequence"]
            final = read_record_page(journal, after_sequence=0, limit=64)["records"]
            for private in [*private_values, request["privateValue"], classification]:
                assert private not in json.dumps(final)
            transitions = [
                entry for entry in final if entry["record"]["transactionId"] == transaction
            ]
            assert [entry["record"]["phase"] for entry in transitions] == ["intent", "commit"]
            assert transitions[0] == intent
            replayed = read_restore_prefix(journal)
            assert "error" not in replayed
            assert replayed["records"] == final
            checkpoint = replayed["checkpoint"]
            assert checkpoint["headSequence"] == len(final)
            assert checkpoint["headHash"] == final[-1]["recordHash"]
            # Each retained policy record holds one prepaid removal, and nothing else is open.
            prepaid = prepaid_removals(journal)
            assert prepaid and checkpoint["unresolvedCount"] == len(prepaid)
            assert transaction not in prepaid
            assert checkpoint["coverageScopes"] == []
            assert checkpoint["baselineHash"] is checkpoint["stateRoot"] is None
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
