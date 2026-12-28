"""Capture task-derived registration with an observed, explicitly uncaptured task parent.

Ticket 41, D6. The accepted task is seeded through the operator role: its input
clocks and provenance are observed facts, not independently captured parents.
Trusted fixture identities exercise the public SDK, real TLS PostgreSQL scopes
and distinct-UID custody, not production OIDC/token/JWKS authentication.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Engine, text
from sqlalchemy.engine import Connection

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
from tools.recovery_capture_fixture import source_profile
from tools.recovery_collection_fixture import collection_actor, collection_call
from tools.recovery_deletion_fixture import owner_content_call
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_task_fixture import seed_accepted_task, stamp
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_TASK_DERIVATION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed task-derivation SDK, TLS PG and distinct-UID custody",
    ),
]

GATE_KEY = 74103106


@dataclass
class _Harness:
    """One registered source process, its TLS database and an operator-only pool."""

    journal: RecoveryJournalFixture
    volume: str
    operator: Engine
    role: str
    instance: str
    principal: UUID
    classification: str

    def call(self, request: dict[str, Any]) -> dict[str, Any]:
        return collection_call(
            self.journal, self.volume, {"principalId": str(self.principal), **request}
        )

    def original(self, deadline: datetime, *, captured: bool = True) -> tuple[UUID, str]:
        """Register one owner original, captured unless explicitly legacy."""
        content, value = uuid4(), "task-source-private-" + uuid4().hex
        registered = self.call(
            {
                "operation": "register",
                "contentId": str(content),
                "privateValue": value,
                "classification": self.classification,
                "contentClass": "input",
                "allowControl": True,
                "deleteBy": deadline.isoformat(),
                **({} if captured else {"omitProfile": True}),
            }
        )
        assert registered.get("readable") is True, registered
        return content, value

    def task_request(self, task: UUID, sources: list[UUID], deadline: datetime) -> dict[str, Any]:
        return {
            "operation": "register_task_derivation",
            "taskId": str(task),
            "contentId": str(uuid4()),
            "sources": [str(item) for item in sources],
            "privateValue": "task-output-private-" + uuid4().hex,
            "classification": self.classification,
            "contentClass": "result",
            "allowControl": False,
            "deleteBy": deadline.isoformat(),
        }

    def records(self) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = read_record_page(self.journal, after_sequence=0, limit=64)[
            "records"
        ]
        return records

    def task_intents(self, content: str) -> list[dict[str, Any]]:
        return [
            entry
            for entry in self.records()
            if entry["record"]["phase"] == "intent"
            and entry["record"]["data"].get("kind") == "task_derivation_planned"
            and entry["record"]["data"]["collectionPlan"]["contentId"] == content
        ]

    def content_absent(self, connection: Connection, content: str) -> bool:
        return bool(
            connection.execute(
                text(
                    "SELECT NOT EXISTS(SELECT 1 FROM control.origin_contents "
                    "WHERE artifact_id=CAST(:id AS uuid)) AND NOT EXISTS(SELECT 1 FROM "
                    "payload.origin_contents WHERE artifact_id=CAST(:id AS uuid))"
                ),
                {"id": content},
            ).scalar_one()
        )


@contextmanager
def _harness(name: str, *, captured: bool = True) -> Iterator[_Harness]:
    """Start custody, one source database and an active owner policy, captured or legacy."""
    journal = RecoveryJournalFixture.start()
    source = None
    operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["deletion", "fencing"]
        journal.replace_registry(registry)
        journal.start_custodian()
        source = RestoreDrillDatabase.start()
        assert isinstance(source, RestoreDrillDatabase)
        owner, principal = uuid4(), uuid4()
        settings, migrator = source.provision(
            name, owner=owner.int, agent=UUID(journal.authority_id).int, network=uuid4().int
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
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="task-capture")
        with source_profile(journal, settings) as volume:
            harness = _Harness(
                journal,
                volume,
                operator,
                settings.database.role,
                settings.instance_id,
                principal,
                "task-private-classification-" + uuid4().hex,
            )
            setup = {"operation": "setup", "policy": policy, "omitProfile": not captured}
            assert "error" not in harness.call(setup)
            yield harness
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()


def test_task_derivation_pins_observed_parent_before_sql_and_survives_precommit_loss() -> None:
    """One independent first plan binds the observed task parent across source loss and retry."""
    gate = None
    with _harness("task_derivation") as h:
        try:
            now = datetime.now(UTC)
            provenance_deadline = now + timedelta(minutes=7)
            task, provenance = seed_accepted_task(
                h.operator,
                h.instance,
                collected_at=now - timedelta(minutes=1),
                input_delete_by=now + timedelta(minutes=8),
                provenance_delete_by=provenance_deadline,
            )
            original_id, original_value = h.original(now + timedelta(minutes=10))
            request = h.task_request(task, [original_id], now + timedelta(minutes=15))
            request["principalId"] = str(h.principal)
            derived_id = request["contentId"]
            with h.operator.begin() as connection:
                before_bytes = connection.execute(
                    text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                ).scalar_one()
                connection.execute(
                    text(f"""
                    CREATE FUNCTION control.task_derivation_gate() RETURNS trigger
                    LANGUAGE plpgsql AS $$ BEGIN
                        PERFORM pg_advisory_xact_lock({GATE_KEY});
                        RETURN NEW;
                    END $$;
                    CREATE TRIGGER task_derivation_fault AFTER INSERT
                        ON payload.origin_contents
                        FOR EACH ROW EXECUTE FUNCTION control.task_derivation_gate();
                """)
                )
            gate = h.operator.connect().execution_options(isolation_level="AUTOCOMMIT")
            gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": GATE_KEY})
            with collection_actor(h.journal, h.volume, {**request, "gated": True}) as actor:
                try:
                    waiting_until = time.monotonic() + 15
                    blocked = None
                    while time.monotonic() < waiting_until:
                        with h.operator.begin() as connection:
                            blocked = connection.execute(
                                text(
                                    "SELECT a.pid FROM pg_locks l JOIN pg_stat_activity a "
                                    "ON a.pid=l.pid WHERE l.locktype='advisory' "
                                    "AND l.objid=:key AND NOT l.granted AND a.usename=:role"
                                ),
                                {"key": GATE_KEY, "role": h.role},
                            ).scalar_one_or_none()
                        if blocked is not None:
                            break
                        if actor.process.poll() is not None:
                            output = actor.process.communicate(timeout=5)[0]
                            raise AssertionError("task source exited before gate: " + output)
                        time.sleep(0.02)
                    assert blocked is not None, "task source never reached its precommit gate"
                    records = h.records()
                    planned = h.task_intents(derived_id)
                    assert len(planned) == 1, "missing independently durable task first plan"
                    intent = planned[0]
                    plan = intent["record"]["data"]["collectionPlan"]
                    assert plan["sourceIds"] == [str(original_id)]
                    parent = plan["taskParent"]
                    assert parent["taskId"] == str(task)
                    assert parent["parentCaptured"] is False
                    assert parent["provenanceSha256"] == (
                        hashlib.sha256(rfc8785.dumps(provenance)).hexdigest()
                    )
                    assert parent["provenanceDeleteBy"] == [stamp(provenance_deadline)]
                    collected = datetime.fromisoformat(plan["collectedAt"])
                    assert datetime.fromisoformat(plan["effectiveDeleteBy"]) == (
                        provenance_deadline
                    )
                    for private in [original_value, request["privateValue"], h.classification]:
                        assert private not in json.dumps(records)
                    transaction = intent["record"]["transactionId"]
                    pending = h.journal.sdk("transaction", role="reader", transactionId=transaction)
                    assert pending["state"] == "pending" and pending["terminalReceipt"] is None
                finally:
                    actor.kill()
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": GATE_KEY})
            waiting_until = time.monotonic() + 5
            settled = False
            while time.monotonic() < waiting_until and not settled:
                with h.operator.begin() as connection:
                    settled = h.content_absent(connection, derived_id) and bool(
                        connection.execute(
                            text(
                                "SELECT NOT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid=:pid)"
                            ),
                            {"pid": blocked},
                        ).scalar_one()
                    )
                time.sleep(0.02)
            assert settled, "rollback not observed"
            with h.operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT payload_bytes FROM control.storage_usage WHERE singleton")
                    ).scalar_one()
                    == before_bytes
                )
            # Switching phase for the rolled-back target must not mint a fresh
            # first clock: custody refuses an original plan for the same content.
            switched = h.call(
                {
                    "operation": "register",
                    "contentId": derived_id,
                    "privateValue": request["privateValue"],
                    "classification": h.classification,
                    "contentClass": "result",
                    "allowControl": False,
                    "deleteBy": request["deleteBy"],
                }
            )
            assert switched == {"error": "journal_conflict", "status": 409}
            retried = h.call(request)
            assert retried["readable"] is True, retried
            assert datetime.fromisoformat(retried["retention"]["collectedAt"]) == collected
            assert datetime.fromisoformat(retried["retention"]["deleteBy"]) == provenance_deadline
            with h.operator.begin() as connection:
                metadata = connection.execute(
                    text(
                        "SELECT metadata FROM payload.origin_contents "
                        "WHERE artifact_id=CAST(:id AS uuid)"
                    ),
                    {"id": derived_id},
                ).scalar_one()
            assert hashlib.sha256(rfc8785.dumps(metadata)).hexdigest() == plan["metadataSha256"]
            completed = h.journal.sdk("transaction", role="reader", transactionId=transaction)
            assert completed["state"] == "committed"
            assert completed["intentReceipt"] == pending["intentReceipt"]
            final = h.records()
            for private in [original_value, request["privateValue"], h.classification]:
                assert private not in json.dumps(final)
            phases = [
                e["record"]["phase"] for e in final if e["record"]["transactionId"] == transaction
            ]
            assert phases == ["intent", "commit"]
            replayed = read_restore_prefix(h.journal)
            assert "error" not in replayed, replayed
            assert replayed["records"] == final
            assert replayed["checkpoint"]["coverageScopes"] == []
        finally:
            if gate is not None:
                try:
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": GATE_KEY})
                finally:
                    gate.close()


def test_unpublished_task_derivation_is_unreadable_until_its_terminal_is_published() -> None:
    """Death after SQL commit denies reads until a retry publishes; forged markers never do."""
    with _harness("task_derivation_publication") as h:
        now = datetime.now(UTC)
        task, _ = seed_accepted_task(
            h.operator,
            h.instance,
            collected_at=now - timedelta(minutes=1),
            input_delete_by=now + timedelta(minutes=9),
            provenance_delete_by=now + timedelta(minutes=9),
        )
        request = h.task_request(task, [], now + timedelta(minutes=15))
        assert h.call({**request, "interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }
        intents = h.task_intents(request["contentId"])
        assert len(intents) == 1
        transaction = intents[0]["record"]["transactionId"]
        pending = h.journal.sdk("transaction", role="reader", transactionId=transaction)
        assert pending["state"] == "pending" and pending["terminalReceipt"] is None
        read = {**request, "operation": "read"}
        assert h.call(read) == {"error": "journal_capture_pending", "status": 503}
        # A new source process retries: it publishes the same intent's terminal.
        retried = h.call(request)
        assert retried["readable"] is True, retried
        completed = h.journal.sdk("transaction", role="reader", transactionId=transaction)
        assert completed["state"] == "committed"
        assert completed["intentReceipt"] == pending["intentReceipt"]
        assert len(h.task_intents(request["contentId"])) == 1

        forged = h.task_request(task, [], now + timedelta(minutes=15))
        assert h.call({**forged, "interruptBeforeTerminal": True}) == {
            "interruptedBeforeTerminal": True
        }
        forged_transaction = h.task_intents(forged["contentId"])[0]["record"]["transactionId"]
        forged_pending = h.journal.sdk(
            "transaction", role="reader", transactionId=forged_transaction
        )
        assert h.call({**forged, "operation": "corruptTaskDerivationPublicationMarker"}) == {
            "corrupted": True
        }
        assert h.call({**forged, "operation": "read"}) == {
            "error": "journal_identity_mismatch",
            "status": 403,
        }, "unsigned local task-derivation progress permitted payload access"
        assert (
            h.journal.sdk("transaction", role="reader", transactionId=forged_transaction)
            == forged_pending
        )


def test_task_derivation_explicit_sources_must_be_captured_parents() -> None:
    """An uncaptured legacy source is refused before custody or SQL, leaving no plan."""
    with _harness("task_derivation_sources", captured=False) as h:
        now = datetime.now(UTC)
        legacy, _ = h.original(now + timedelta(minutes=10), captured=False)
        task, _ = seed_accepted_task(
            h.operator,
            h.instance,
            collected_at=now - timedelta(minutes=1),
            input_delete_by=now + timedelta(minutes=9),
            provenance_delete_by=now + timedelta(minutes=9),
        )
        request = h.task_request(task, [legacy], now + timedelta(minutes=15))
        assert h.call(request) == {"error": "source_evidence_missing", "status": 409}
        assert h.task_intents(request["contentId"]) == []
        with h.operator.begin() as connection:
            assert h.content_absent(connection, request["contentId"])


def test_task_derivation_fails_without_writing_while_custody_is_unavailable() -> None:
    """A stopped custodian denies registration; resuming permits the same first plan."""
    with _harness("task_derivation_outage") as h:
        now = datetime.now(UTC)
        task, _ = seed_accepted_task(
            h.operator,
            h.instance,
            collected_at=now - timedelta(minutes=1),
            input_delete_by=now + timedelta(minutes=9),
            provenance_delete_by=now + timedelta(minutes=9),
        )
        request = h.task_request(task, [], now + timedelta(minutes=15))
        h.journal.pause_custodian()
        try:
            refused = h.call(request)
        finally:
            h.journal.resume_custodian()
        assert refused.get("status") == 503, refused
        with h.operator.begin() as connection:
            assert h.content_absent(connection, request["contentId"])
        retried = h.call(request)
        assert retried["readable"] is True, retried
        assert len(h.task_intents(request["contentId"])) == 1


def test_enrolled_source_refuses_task_derivation_after_its_profile_is_removed() -> None:
    """Omitting the profile after enrollment cannot fall back to uncaptured task derivation."""
    with _harness("task_derivation_omitted_profile") as h:
        now = datetime.now(UTC)
        # A captured original enrolls this source as a collection producer.
        h.original(now + timedelta(minutes=10))
        task, _ = seed_accepted_task(
            h.operator,
            h.instance,
            collected_at=now - timedelta(minutes=1),
            input_delete_by=now + timedelta(minutes=9),
            provenance_delete_by=now + timedelta(minutes=9),
        )
        request = h.task_request(task, [], now + timedelta(minutes=15))
        assert h.call({**request, "omitProfile": True}) == {
            "error": "journal_profile_required",
            "status": 503,
        }
        assert h.task_intents(request["contentId"]) == []
        with h.operator.begin() as connection:
            assert h.content_absent(connection, request["contentId"])


def test_non_owner_cannot_register_task_derivation() -> None:
    """An identity without owner authority is refused before custody or SQL writes."""
    with _harness("task_derivation_non_owner") as h:
        now = datetime.now(UTC)
        task, _ = seed_accepted_task(
            h.operator,
            h.instance,
            collected_at=now - timedelta(minutes=1),
            input_delete_by=now + timedelta(minutes=9),
            provenance_delete_by=now + timedelta(minutes=9),
        )
        request = h.task_request(task, [], now + timedelta(minutes=15))
        refused = h.call({**request, "principalId": str(uuid4())})
        assert refused.get("status") in {401, 403}, refused
        assert h.task_intents(request["contentId"]) == []
        with h.operator.begin() as connection:
            assert h.content_absent(connection, request["contentId"])


def test_concurrent_conflicting_task_derivations_keep_one_first_plan() -> None:
    """Two sources racing different bytes for one content commit exactly one first plan."""
    with _harness("task_derivation_race") as h:
        now = datetime.now(UTC)
        task, _ = seed_accepted_task(
            h.operator,
            h.instance,
            collected_at=now - timedelta(minutes=1),
            input_delete_by=now + timedelta(minutes=9),
            provenance_delete_by=now + timedelta(minutes=9),
        )
        first = h.task_request(task, [], now + timedelta(minutes=15))
        first["principalId"] = str(h.principal)
        second = {**first, "privateValue": "task-output-private-" + uuid4().hex}
        outputs = []
        with (
            collection_actor(h.journal, h.volume, first) as one,
            collection_actor(h.journal, h.volume, second) as two,
        ):
            for actor in (one, two):
                stdout, _ = actor.process.communicate(timeout=120)
                outputs.append(json.loads(stdout.strip().splitlines()[-1]))
        winners = [output for output in outputs if output.get("readable") is True]
        losers = [output for output in outputs if "error" in output]
        assert len(winners) == 1 and len(losers) == 1, outputs
        assert losers[0] in (
            {"error": "journal_conflict", "status": 409},
            {"error": "conflict", "status": 409},
        ), losers
        assert len(h.task_intents(first["contentId"])) == 1
        with h.operator.begin() as connection:
            stored = connection.execute(
                text(
                    "SELECT data FROM payload.origin_contents WHERE artifact_id=CAST(:id AS uuid)"
                ),
                {"id": first["contentId"]},
            ).scalar_one()
        assert stored in (first["privateValue"].encode(), second["privateValue"].encode())


def test_task_derived_content_expires_and_is_removed_while_custody_is_down() -> None:
    """Mandatory expiry and removal never wait for custody; publication stays explicitly pending."""
    with _harness("task_derivation_expiry_outage") as h:
        now = datetime.now(UTC)
        deadline = now + timedelta(seconds=40)
        task, _ = seed_accepted_task(
            h.operator,
            h.instance,
            collected_at=now - timedelta(minutes=1),
            input_delete_by=now + timedelta(minutes=9),
            provenance_delete_by=deadline,
        )
        request = h.task_request(task, [], now + timedelta(minutes=15))
        registered = h.call(request)
        assert registered["readable"] is True, registered
        assert datetime.fromisoformat(registered["retention"]["deleteBy"]) == deadline
        h.journal.pause_custodian()
        try:
            time.sleep(max(0.0, (deadline - datetime.now(UTC)).total_seconds()) + 1)
            assert h.call({**request, "operation": "read"}).get("status") == 410
            poll = owner_content_call(
                h.journal,
                h.volume,
                {
                    "operation": "poll",
                    "principalId": str(h.principal),
                    "contentId": request["contentId"],
                },
            )
            assert poll == {"error": "journal_capture_pending", "status": 503}, poll
            with h.operator.begin() as connection:
                payload_gone = connection.execute(
                    text(
                        "SELECT NOT EXISTS(SELECT 1 FROM payload.origin_contents "
                        "WHERE artifact_id=CAST(:id AS uuid))"
                    ),
                    {"id": request["contentId"]},
                ).scalar_one()
            assert payload_gone, "mandatory removal waited for custody"
        finally:
            h.journal.resume_custodian()
        published = owner_content_call(
            h.journal,
            h.volume,
            {
                "operation": "publish",
                "principalId": str(h.principal),
                "contentId": request["contentId"],
            },
        )
        assert published == {"pending": False}, published
        removed = [
            entry
            for entry in h.records()
            if entry["record"]["phase"] == "commit"
            and entry["record"]["data"].get("kind") == "content_local_removed"
            and entry["record"]["data"]["contentId"] == request["contentId"]
        ]
        assert len(removed) == 1
        # The removed content gives its relay back, and the first plan cannot restart.
        assert h.call({"operation": "reclaim_content"}) == {"reclaimed": True}
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM control.recovery_task_derivation_outbox")
                ).scalar_one()
                == 0
            )
        assert h.call({**request, "operation": "read"}).get("status") == 410
        assert "error" in h.call(request)
        assert len(h.task_intents(request["contentId"])) == 1


def test_malformed_retained_task_provenance_refuses_with_a_typed_fault() -> None:
    """Unexpected retained provenance shape refuses before custody, never as a raw error."""
    with _harness("task_derivation_malformed") as h:
        now = datetime.now(UTC)
        task, _ = seed_accepted_task(
            h.operator,
            h.instance,
            collected_at=now - timedelta(minutes=1),
            input_delete_by=now + timedelta(minutes=9),
            provenance_delete_by=now + timedelta(minutes=9),
        )
        with h.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE payload.work_tasks SET provenance=CAST(:value AS jsonb) "
                    "WHERE task_id=:task"
                ),
                {"task": task, "value": json.dumps({"unexpected": True})},
            )
        request = h.task_request(task, [], now + timedelta(minutes=15))
        assert h.call(request) == {"error": "source_evidence_missing", "status": 409}
        assert h.task_intents(request["contentId"]) == []
