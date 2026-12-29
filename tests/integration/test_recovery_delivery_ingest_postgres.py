"""Capture event ingest (P2), event expiry (P3) and cleanup expiry (P4) as installed.

Ticket 48 WP3 installed cases (matrix "Installed PostgreSQL cases", rows
P2-P3 and P4). Every case drives the genuine source SDK process through the
collection fixture (``receive_event`` and ``ingest_event``) against TLS
PostgreSQL and a distinct-UID custodian whose registry grants the producer
the ``delivery`` and ``accounting`` scopes. The P4 case runs the installed
retention cleanup function as the operator and publishes the ticket 41
removal through the fixture.

The P2 and P3 cases need the ticket 48 V1 receipt capture (WP1): an event
receipt only becomes routable once its ``receipt_recorded`` terminal is
published. Run them on the merged ticket branch. They are gated by
``MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1`` and collect and skip otherwise.
"""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4, uuid5

import pytest
from sqlalchemy import text

from mycelial.policy import parse_policy_toml
from mycelial.services.database import create_pool
from mycelial.services.recovery_gap_closure import closable_gaps, close_gaps
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_recovery_consent_postgres import _Harness
from tests.integration.test_recovery_payload_planning_postgres import _setup
from tools.recovery_capture_fixture import source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.restore_drill_fixture import RestoreDrillDatabase

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_DELIVERY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed delivery capture, TLS PG, and distinct-UID custody",
    ),
]

EVENT_TYPE = {"name": "changed", "version": "1"}
# Long enough that a receipt through a fresh source process lands before expiry.
EXPIRY_SECONDS = 10


@contextmanager
def _delivery_harness(name: str) -> Iterator[_Harness]:
    """Provision source, operator and custody with delivery and accounting capture."""
    journal = RecoveryJournalFixture.start(total_bytes=67108864)
    source = None
    operator = None
    try:
        registry = journal.read_registry()
        registry["registryRevision"] += 1
        for producer in registry["authorities"][0]["sources"]:
            producer["scopes"] = ["accounting", "deletion", "delivery", "fencing"]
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
                    "scopes=scopes || CAST(:scopes AS text[]) WHERE principal_id=:old"
                ),
                {
                    "id": principal,
                    "old": UUID(int=301),
                    "scopes": [
                        "owner:artifact:manage",
                        "owner:policy:manage",
                        "owner:event:publish",
                    ],
                },
            )
        policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="delivery-ingest")
        with source_profile(journal, settings) as volume:
            harness = _Harness(
                journal,
                source,
                operator,
                volume,
                principal,
                settings.database.role,
                settings,
                migrator,
                capture_accounting=True,
            )
            assert "error" not in harness.call({"operation": "setup", "policy": policy})
            yield harness
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()


def _subscribed_source(h: _Harness) -> tuple[str, str]:
    """Register one event source for the harness publisher and subscribe one goal to it."""
    from tools.recovery_event_fixture import event_configuration_call
    from tools.recovery_floor_fixture import retention_operator_profile

    source = "private-ingest-source-" + uuid4().hex
    # Registration is an operator action under its own producer identity (the
    # runtime producer is refused), as in the ticket 41 event-bound cases. Event
    # sources admit only finite signals (``validate_signal_source``).
    with retention_operator_profile(h.journal, h.settings, h.migrator) as (volume, _service):
        registered = event_configuration_call(
            h.journal,
            volume,
            {
                "principalId": str(h.principal),
                "sourceId": source,
                "typeName": EVENT_TYPE["name"],
                "typeVersion": EVENT_TYPE["version"],
                "payloadSchema": {"enum": [1]},
            },
        )
    assert registered.get("registered") is True, registered
    goal = _setup(h)
    # ``goal_event_sources`` references ``goal_watches``: install the watch
    # through the installed controller first (a long interval, so no tick runs).
    assert h.call({"operation": "goal_watch", "goalId": goal, "intervalSeconds": 86400}) == {
        "watched": True
    }
    # The fixture has no subscribe operation; the operator writes the same
    # exact-publisher binding ``GoalController.subscribe`` would.
    with h.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.goal_event_sources VALUES "
                "(:goal,:principal,:source,:name,:version)"
            ),
            {"goal": goal, "principal": h.principal, "source": source, **EVENT_TYPE},
        )
    return source, goal


def _receive(h: _Harness, source: str, *, expires_in: float | None = None) -> UUID:
    event: dict[str, Any] = {
        "sourceId": source,
        "eventId": "private-event-" + uuid4().hex,
        "typeRef": EVENT_TYPE,
        "payload": 1,
    }
    if expires_in is not None:
        expires = datetime.now(UTC) + timedelta(seconds=expires_in)
        # The protocol Time pattern requires a UTC "Z" suffix.
        event["expiresAt"] = expires.isoformat().replace("+00:00", "Z")
    receipt = h.call({"operation": "receive_event", "event": event})
    assert "receiptId" in receipt, receipt
    return UUID(receipt["receiptId"])


def _inbox(h: _Harness, receipt: UUID) -> tuple[str, str | None, int, int]:
    """Return the receipt's state and disposition and the held inbox counters."""
    with h.operator.begin() as connection:
        state, disposition, principal = connection.execute(
            text("SELECT state,disposition,principal_id FROM control.inbox WHERE receipt_id=:id"),
            {"id": receipt},
        ).one()
        total = connection.execute(
            text("SELECT inbox FROM control.delivery_usage WHERE singleton")
        ).scalar_one()
        publisher = connection.execute(
            text("SELECT inbox FROM control.delivery_publishers WHERE principal_id=:id"),
            {"id": principal},
        ).scalar_one()
    return state, disposition, int(total), int(publisher)


def _changes(h: _Harness, receipt: UUID) -> list[tuple[str, bool]]:
    """Return ``(operation, published)`` for each relay of one inbox row, in order."""
    with h.operator.begin() as connection:
        rows = connection.execute(
            text(
                "SELECT capsule->'plan'->>'operation',terminal_receipt IS NOT NULL "
                "FROM control.recovery_delivery_changes "
                "WHERE family='inbox' AND row_id=:id ORDER BY ordinal"
            ),
            {"id": receipt},
        ).all()
    return [(str(operation), bool(published)) for operation, published in rows]


def _gap(h: _Harness, receipt: UUID) -> UUID | None:
    with h.operator.begin() as connection:
        return connection.execute(
            text(
                "SELECT first_change_id FROM control.recovery_delivery_gaps "
                "WHERE family='inbox' AND row_id=:id"
            ),
            {"id": receipt},
        ).scalar_one_or_none()


def _delivery_records(h: _Harness, operation: str) -> list[dict[str, Any]]:
    return [
        entry["record"]
        for entry in all_records(h.journal)
        if entry["record"]["phase"] == "commit"
        and entry["record"]["data"].get("kind") == "delivery_changed"
        and entry["record"]["data"]["plan"]["operation"] == operation
    ]


def test_event_ingest_publishes_before_wake_and_survives_source_loss() -> None:
    with _delivery_harness("delivery_ingest_normal") as h:
        source, goal = _subscribed_source(h)
        receipt = _receive(h, source)
        _, _, total, publisher = _inbox(h, receipt)
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        assert _changes(h, receipt) == [("receipt_recorded", True), ("event_ingested", True)]
        assert _inbox(h, receipt) == ("processed", None, total - 1, publisher - 1)
        records = _delivery_records(h, "event_ingested")
        assert len(records) == 1  # one committed record per change
        after = records[-1]["data"]["after"]
        assert after["processing"]["goalIds"] == [goal]
        assert after["queue"]["delta"] == -1
        assert after["quotaChangeId"] is not None
        # R: a retry finds nothing pending and never wakes the goal again.
        assert h.call({"operation": "ingest_event"}) == {"processed": False}
        before = all_records(h.journal)
        encoded = json.dumps(before)
        assert source not in encoded and "private-event-" not in encoded
        # L: the restore reader authenticates the chain and grants no coverage.
        h.operator.dispose()
        h.source.destroy_database_volume()
        restored = read_restore_prefix(h.journal)
        assert "error" not in restored, restored
        assert restored["records"] == before
        assert restored["checkpoint"]["coverageScopes"] == []


def test_refused_event_leaves_other_work_available() -> None:
    with _delivery_harness("delivery_ingest_refused") as h:
        source, _ = _subscribed_source(h)
        receipt = _receive(h, source)
        _, _, _, held = _inbox(h, receipt)

        def fill(count: int) -> None:
            with h.operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.delivery_publishers SET inbox=:n WHERE principal_id=:id"),
                    {"n": count, "id": h.principal},
                )

        fill(1000)
        event = {
            "sourceId": source,
            "eventId": "private-event-" + uuid4().hex,
            "typeRef": EVENT_TYPE,
            "payload": 1,
        }
        refused = h.call({"operation": "receive_event", "event": event})
        assert refused == {"error": "rate_limited", "status": 429}
        # The refused event is not sent again. Its queue is still full, but
        # processing can release a slot, and then a different event is admitted.
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        fill(held - 1)
        _receive(h, source)


def test_custody_outage_refuses_ingest_and_keeps_the_event_pending() -> None:
    with _delivery_harness("delivery_ingest_outage") as h:
        source, _ = _subscribed_source(h)
        receipt = _receive(h, source)
        held = _inbox(h, receipt)
        h.journal.pause_custodian()
        try:
            refused = h.call({"operation": "ingest_event"})
        finally:
            h.journal.resume_custodian()
        assert refused.get("error") in {"journal_unavailable", "journal_capture_pending"}, refused
        assert _inbox(h, receipt) == held
        assert _changes(h, receipt) == [("receipt_recorded", True)]
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        assert _changes(h, receipt)[-1] == ("event_ingested", True)


def test_ingest_interrupted_before_terminal_never_reroutes_the_event() -> None:
    with _delivery_harness("delivery_ingest_interrupt") as h:
        source, _ = _subscribed_source(h)
        receipt = _receive(h, source)
        interrupted = h.call(
            {
                "operation": "ingest_event",
                "interruptBeforeTerminal": True,
                "interruptKind": "delivery_changed",
            }
        )
        assert interrupted == {"interruptedBeforeTerminal": True}
        assert _changes(h, receipt) == [("receipt_recorded", True), ("event_ingested", False)]
        with h.operator.begin() as connection:
            woken = connection.execute(
                text("SELECT count(*) FROM control.goal_events WHERE receipt_id=:id"),
                {"id": receipt},
            ).scalar_one()
        assert woken == 1
        # The committed SQL is never rerun: the row is processed, so a later
        # ingest neither wakes the goal again nor re-reserves its intent.
        assert h.call({"operation": "ingest_event"}) == {"processed": False}
        assert _changes(h, receipt) == [("receipt_recorded", True), ("event_ingested", False)]


def _settle_then_close_the_gap(h: _Harness, receipt: UUID, total: int, publisher: int) -> None:
    """Record the missed expiry under its gap, then close the gap as a planned stop does."""
    administrator = create_pool(
        h.source.operator_settings().model_copy(update={"name": h.settings.database.name}),
        1,
        control=False,
    )

    def closes() -> int:
        with administrator.begin() as connection:
            connection.execute(text("SET LOCAL session_replication_role='replica'"))
            signed = closable_gaps(connection)
            close_gaps(connection, signed)
        return 0 if signed is None else signed.count

    try:
        # The gap is the only mark of the held place, so a stop keeps it.
        assert closes() == 0 and _gap(h, receipt) is not None
        held = ("processed", "expired_content", total, publisher)
        # Without custody the place stays held.
        h.journal.pause_custodian()
        try:
            assert h.call({"operation": "ingest_event"}) == {"processed": False}
        finally:
            h.journal.resume_custodian()
        assert _inbox(h, receipt) == held
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        assert _changes(h, receipt) == [("receipt_recorded", True), ("event_expired", True)]
        released = ("processed", "expired_content", total - 1, publisher - 1)
        assert _inbox(h, receipt) == released
        after = _delivery_records(h, "event_expired")[-1]["data"]["after"]
        assert after["processing"]["expiredBound"] == "expires_at"
        # The place is released one time only, with the gap and without it.
        assert h.call({"operation": "ingest_event"}) == {"processed": False}
        assert _gap(h, receipt) is not None
        assert closes() == 1 and _gap(h, receipt) is None
        assert h.call({"operation": "ingest_event"}) == {"processed": False}
        assert _inbox(h, receipt) == released
    finally:
        administrator.dispose()


def test_expired_event_commits_with_a_gap_and_keeps_its_slot_held() -> None:
    with _delivery_harness("delivery_expiry_gap") as h:
        source, _ = _subscribed_source(h)
        receipt = _receive(h, source, expires_in=EXPIRY_SECONDS)
        _, _, total, publisher = _inbox(h, receipt)
        time.sleep(EXPIRY_SECONDS + 0.5)
        h.journal.pause_custodian()
        try:
            assert h.call({"operation": "ingest_event"}) == {"processed": True}
        finally:
            h.journal.resume_custodian()
        # The expiry applied immediately; its proof is an explicit sticky gap.
        assert _gap(h, receipt) == uuid5(receipt, "event_expired")
        assert _changes(h, receipt) == [("receipt_recorded", True)]
        # The slot is not reusable until a terminal proves the release.
        assert _inbox(h, receipt) == ("processed", "expired_content", total, publisher)
        _settle_then_close_the_gap(h, receipt, total, publisher)


def test_expired_event_with_custody_releases_after_its_terminal() -> None:
    with _delivery_harness("delivery_expiry_normal") as h:
        source, _ = _subscribed_source(h)
        receipt = _receive(h, source, expires_in=EXPIRY_SECONDS)
        _, _, total, publisher = _inbox(h, receipt)
        time.sleep(EXPIRY_SECONDS + 0.5)
        assert h.call({"operation": "ingest_event"}) == {"processed": True}
        assert _changes(h, receipt) == [("receipt_recorded", True), ("event_expired", True)]
        assert _gap(h, receipt) is None
        assert _inbox(h, receipt) == ("processed", "expired_content", total - 1, publisher - 1)
        after = _delivery_records(h, "event_expired")[-1]["data"]["after"]
        # The journal keeps the closed model with its empty fields: the expiry
        # names its elapsed bound and wakes, claims and enqueues nothing.
        assert after["processing"] == {
            "route": "expiry",
            "coordinatorGeneration": None,
            "holderId": None,
            "intentIds": [],
            "goalIds": [],
            "evaluationIds": [],
            "expiredBound": "expires_at",
        }
        receipt_record = _delivery_records(h, "receipt_recorded")[-1]["data"]["after"]
        # L: the original clocks are kept, never the clock of the expiry.
        assert after["receivedAt"] == receipt_record["receivedAt"]
        assert after["historyDeleteBy"] == receipt_record["historyDeleteBy"]


def test_cleanup_expires_a_pending_event_without_custody_and_publishes_its_removal() -> None:
    """P4 (decision 14): no delivery record; the ticket 41 removal is the join input."""
    with _delivery_harness("delivery_cleanup_expiry") as h:
        source, _ = _subscribed_source(h)
        receipt = _receive(h, source, expires_in=EXPIRY_SECONDS)
        _, _, total, publisher = _inbox(h, receipt)
        time.sleep(EXPIRY_SECONDS + 0.5)
        h.journal.pause_custodian()
        try:
            with h.operator.begin() as connection:
                removed = list(
                    connection.execute(
                        text("SELECT * FROM control.cleanup_expired_payloads(64)")
                    ).mappings()
                )
            assert any(row["record_key"] == str(receipt) and row["removed"] for row in removed)
            with h.operator.begin() as connection:
                body = connection.execute(
                    text("SELECT body FROM payload.deliveries WHERE id=:id"), {"id": receipt}
                ).scalar_one()
            assert body is None
            assert _inbox(h, receipt) == (
                "processed",
                "expired_content",
                total - 1,
                publisher - 1,
            )
            # Cleanup adds no delivery relay or gap of its own.
            assert _changes(h, receipt) == [("receipt_recorded", True)]
            assert _gap(h, receipt) is None
        finally:
            h.journal.resume_custodian()
        assert h.call({"operation": "publish_record_removals"}) == {"pending": False}
        removals = [
            entry["record"]["data"]
            for entry in all_records(h.journal)
            if entry["record"]["data"].get("kind") == "record_local_removed"
            and entry["record"]["data"]["removalPlan"]["firstBoundPlan"]["recordRef"]["recordKind"]
            == "inbox"
        ]
        assert removals, "the ticket 41 inbox removal is the P4 join input"
        assert h.call({"operation": "ingest_event"}) == {"processed": False}
