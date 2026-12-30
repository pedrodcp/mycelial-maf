"""Capture the coordinator seam through its installed driver (ticket 48 WP2).

Rows P1, D1-D5 and X3 of the delivery matrix, against real TLS PostgreSQL at
schema 81 and the provider's independent distinct-UID custody. Every source
step runs in a fresh source process through ``tools/recovery_delivery_fixture``
(decision 15), so each call is also a restart. The host checks only committed
rows and the public journal pages.

The pending event is received through the installed owner SDK, which records
and publishes its V1 ``receipt_recorded`` relay before returning. The bounded
X1 adoption sweep still runs first; with V1 capture present it adopts nothing.

These cases are not run by default: they need the Docker rig and set
``MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1``.
"""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, text

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_DELIVERY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires the installed coordinator driver, TLS PostgreSQL and separate custody",
    ),
]

RECIPIENT = "00000000-0000-4000-8000-000000000499"
PAYLOAD = "operator-selected-signal"


@dataclass
class _Harness:
    """Bind one disposable source database, registered custody and the source volume."""

    journal: Any
    operator: Engine
    volume: str
    principal: UUID
    settings: Any

    def call(self, request: dict[str, Any]) -> dict[str, Any]:
        """Call the installed owner SDK (event receipt) as the registered source."""
        from tools.recovery_collection_fixture import collection_call

        return collection_call(
            self.journal, self.volume, {"principalId": str(self.principal), **request}
        )

    def drive(self, request: dict[str, Any]) -> dict[str, Any]:
        """Run one coordinator operation in a fresh installed source process."""
        from tools.recovery_delivery_fixture import delivery_call

        release(self)
        return delivery_call(
            self.journal, self.volume, {"principalId": str(self.principal), **request}
        )

    def rows(self, sql: str, **parameters: Any) -> list[Any]:
        with self.operator.begin() as connection:
            return list(connection.execute(text(sql), parameters).all())

    def value(self, sql: str, **parameters: Any) -> Any:
        with self.operator.begin() as connection:
            return connection.execute(text(sql), parameters).scalar_one_or_none()


@contextmanager
def _harness(name: str, *, custody_bytes: int = 16777216) -> Iterator[_Harness]:
    """Start custody whose producer may record delivery and accounting scopes."""
    from mycelial.policy import parse_policy_toml
    from mycelial.services.database import create_pool
    from tools.recovery_capture_fixture import source_profile
    from tools.recovery_journal_fixture import RecoveryJournalFixture
    from tools.restore_drill_fixture import RestoreDrillDatabase

    journal = RecoveryJournalFixture.start(total_bytes=custody_bytes)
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
                    "UPDATE control.principals SET principal_id=:id,scopes=scopes || "
                    "CAST(:scopes AS text[]) WHERE principal_id=:old"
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
        policy.update(ownerId=str(owner), agentId=settings.instance_id, name="delivery-capture")
        with source_profile(journal, settings) as volume:
            harness = _Harness(journal, operator, volume, principal, settings)
            assert "error" not in harness.call(
                {"operation": "setup", "policy": policy, "omitProfile": True}
            )
            yield harness
    finally:
        if operator is not None:
            operator.dispose()
        if source is not None:
            source.close()
        journal.close()


def release(h: _Harness) -> None:
    """End the previous process's lease so the next fresh process can acquire."""
    with h.operator.begin() as connection:
        connection.execute(text("UPDATE control.coordinator SET expires_at='-infinity'"))


def message(h: _Harness) -> dict[str, Any]:
    """A trusted local stop message from this agent (``enqueue`` admits only stops)."""
    return {
        "protocolVersion": "1",
        "kind": "work.withdraw",
        "messageId": str(uuid4()),
        "sentAt": "2026-11-23T12:00:00Z",
        "networkId": h.settings.network_id,
        "senderAgentId": h.settings.instance_id,
        "recipientAgentId": RECIPIENT,
        "payload": {"requestId": str(uuid4())},
    }


def received_event(h: _Harness) -> UUID:
    """Receive one owner event through the installed SDK and make its head published."""
    from mycelial.services.operator import register_event_source

    register_event_source(
        h.operator, h.principal, "delivery-source", "changed", "1", {"const": PAYLOAD}
    )
    event = {
        "sourceId": "delivery-source",
        "eventId": str(uuid4()),
        "typeRef": {"name": "changed", "version": "1"},
        "payload": PAYLOAD,
    }
    receipt = h.call({"operation": "receive_event", "event": event})
    assert "error" not in receipt, receipt
    h.drive({"operation": "adopt"})
    return UUID(receipt["receiptId"])


def intents(h: _Harness, count: int) -> list[dict[str, Any]]:
    return [{"intentId": str(uuid4()), "message": message(h)} for _ in range(count)]


def relays(h: _Harness, operation: str) -> list[Any]:
    """The relay rows of one delivery operation: (row, published)."""
    return h.rows(
        "SELECT row_id,terminal_receipt IS NOT NULL AS published "
        "FROM control.recovery_delivery_changes "
        "WHERE capsule->'plan'->>'operation'=:operation ORDER BY ordinal",
        operation=operation,
    )


def records(h: _Harness, operation: str) -> list[dict[str, Any]]:
    """Committed public journal records of one delivery operation."""
    from tests.integration.record_removal_fixtures import all_records

    return [
        item["record"]["data"]
        for item in all_records(h.journal)
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "delivery_changed"
        and item["record"]["data"]["plan"]["operation"] == operation
    ]


def outbox(h: _Harness, intent: str) -> tuple[str, int]:
    (row,) = h.rows(
        "SELECT state,attempt_generation FROM control.outbox WHERE intent_id=:id", id=UUID(intent)
    )
    return str(row[0]), int(row[1])


def processed_with_one_intent(h: _Harness) -> str:
    """P1 then D1 for one stop message; return its intent ID."""
    received_event(h)
    planned = intents(h, 1)
    assert h.drive({"operation": "process", "intents": planned})["processed"] is True
    return str(planned[0]["intentId"])


def await_due(h: _Harness) -> None:
    """Let the next attempt be due without waiting for the ten-second claim."""
    with h.operator.begin() as connection:
        connection.execute(text("UPDATE control.outbox SET due_at='-infinity'"))
    time.sleep(0.1)


# -- P1 and D1 ---------------------------------------------------------------------


def test_p1_processes_with_two_outbox_intents_and_publishes_before_returning() -> None:
    with _harness("delivery_p1_normal") as h:
        receipt = received_event(h)
        planned = intents(h, 2)
        usage = h.rows("SELECT inbox,outbox FROM control.delivery_usage")[0]
        result = h.drive({"operation": "process", "intents": planned})
        assert result["processed"] is True and result["handlerRuns"] == 1
        assert h.value("SELECT state FROM control.inbox WHERE receipt_id=:id", id=receipt) == (
            "processed"
        )
        after = h.rows("SELECT inbox,outbox FROM control.delivery_usage")[0]
        assert (after[0], after[1]) == (usage[0] - 1, usage[1] + 2)
        assert [tuple(r) for r in relays(h, "inbox_processed")] == [(receipt, True)]
        assert {(str(r[0]), r[1]) for r in relays(h, "intent_enqueued")} == {
            (item["intentId"], True) for item in planned
        }
        (processed,) = records(h, "inbox_processed")
        assert processed["after"]["processing"]["intentIds"] == sorted(
            item["intentId"] for item in planned
        )
        assert processed["after"]["queue"]["delta"] == -1
        text_records = json.dumps(records(h, "intent_enqueued") + [processed])
        assert PAYLOAD not in text_records and "requestId" not in text_records


def test_p1_custody_outage_leaves_the_row_pending_and_held() -> None:
    with _harness("delivery_p1_outage") as h:
        receipt = received_event(h)
        usage = h.rows("SELECT inbox,outbox FROM control.delivery_usage")[0]
        h.journal.pause_custodian()
        try:
            refused = h.drive({"operation": "process", "intents": intents(h, 1)})
        finally:
            h.journal.resume_custodian()
        # Refused at custody before any claim, handler run or send (observed
        # exactly on the installed rig; the driver reports no handler count).
        assert refused == {"error": "journal_unavailable", "status": 503, "sent": 0}, refused
        assert h.value("SELECT state FROM control.inbox WHERE receipt_id=:id", id=receipt) == (
            "pending"
        )
        assert tuple(h.rows("SELECT inbox,outbox FROM control.delivery_usage")[0]) == tuple(usage)
        assert h.value("SELECT count(*) FROM control.outbox") == 0
        assert relays(h, "inbox_processed") == []
        assert h.value("SELECT cleaned FROM control.retention_health") == 0


def test_p1_source_exit_before_terminal_never_reruns_the_handler() -> None:
    with _harness("delivery_p1_exit") as h:
        receipt = received_event(h)
        exited = h.drive(
            {
                "operation": "process",
                "intents": intents(h, 1),
                "interruptBeforeTerminal": "inbox_processed",
            }
        )
        assert exited == {"interruptedBeforeTerminal": "inbox_processed"}
        assert [tuple(r) for r in relays(h, "inbox_processed")] == [(receipt, False)]
        # The next process publishes the historical relay first and finds no work.
        again = h.drive({"operation": "process"})
        assert again["processed"] is False and again["handlerRuns"] == 1
        assert [tuple(r) for r in relays(h, "inbox_processed")] == [(receipt, True)]


def test_p1_two_holders_one_winner() -> None:
    with _harness("delivery_p1_holders") as h:
        received_event(h)
        result = h.drive({"operation": "process_two_holders", "intents": intents(h, 1)})
        assert result["secondAcquired"] is False
        # The loser is refused before any claim or handler run. The installed
        # run refuses it with ``journal_capture_pending`` (the ticket 43 lease
        # proof check), not ``coordinator_fenced``.
        assert result["secondError"] == "journal_capture_pending"
        assert result["firstProcessed"] is True and result["handlerRuns"] == 1
        assert len(relays(h, "inbox_processed")) == 1


# -- D1, D2, D3 ------------------------------------------------------------------


def test_d1_to_d3_dispatch_publishes_the_claim_before_sending() -> None:
    with _harness("delivery_dispatch_normal") as h:
        intent = processed_with_one_intent(h)
        result = h.drive({"operation": "dispatch", "transport": "deliver"})
        assert result["dispatched"] is True and result["sent"] == 1
        assert outbox(h, intent) == ("recorded", 1)
        assert [r[1] for r in relays(h, "send_claimed")] == [True]
        assert [r[1] for r in relays(h, "send_recorded")] == [True]
        (recorded,) = records(h, "send_recorded")
        assert recorded["after"]["receipt"]["commandId"] == recorded["after"]["messageId"]
        assert "statusPath" not in json.dumps(recorded) and "/receipts/" not in json.dumps(recorded)
        # R-2 (decision 40): each relay charge commits a ticket 44 storage
        # change while accounting is enrolled, and the capsule names it.
        enrolled = h.value(
            "SELECT EXISTS(SELECT FROM control.recovery_accounting_changes_enrollment)"
        )
        for operation in ("send_claimed", "send_recorded"):
            (capsule,) = records(h, operation)
            change = capsule["after"]["quotaChangeId"]
            if not enrolled:
                assert change is None
                continue
            assert change is not None
            assert h.value(
                "SELECT EXISTS(SELECT FROM control.recovery_accounting_changes "
                "WHERE change_id=:id)",
                id=UUID(change),
            )
        assert h.drive({"operation": "dispatch"})["dispatched"] is False


def test_d2_source_exit_after_the_claim_sends_nothing_until_published() -> None:
    with _harness("delivery_dispatch_exit") as h:
        intent = processed_with_one_intent(h)
        exited = h.drive({"operation": "dispatch", "interruptBeforeTerminal": "send_claimed"})
        assert exited == {"interruptedBeforeTerminal": "send_claimed"}
        assert outbox(h, intent) == ("uncertain", 1)
        assert [r[1] for r in relays(h, "send_claimed")] == [False]
        # The retry publishes the spent claim, then sends once as attempt 2.
        await_due(h)
        result = h.drive({"operation": "dispatch", "transport": "deliver"})
        assert result["dispatched"] is True and result["sent"] == 1
        assert outbox(h, intent) == ("recorded", 2)
        assert [r[1] for r in relays(h, "send_claimed")] == [True, True]


def test_d4_lost_reply_stays_uncertain_and_the_retry_records_once() -> None:
    with _harness("delivery_dispatch_lost") as h:
        intent = processed_with_one_intent(h)
        held = h.value("SELECT outbox FROM control.delivery_usage")
        lost = h.drive({"operation": "dispatch", "transport": "lost_reply"})
        assert lost == {"lostReply": True, "sent": 1, "handlerRuns": 1}
        # Restart keeps uncertain, the attempt count and the slot.
        assert outbox(h, intent) == ("uncertain", 1)
        assert h.value("SELECT outbox FROM control.delivery_usage") == held
        assert relays(h, "send_recorded") == []
        invalid = h.drive({"operation": "dispatch", "transport": "invalid"})
        if invalid.get("sent") == 1:
            # The claim was due again (a fresh driver can outlast the claim):
            # the invalid reply is refused and nothing is recorded.
            assert invalid == {"error": "invalid_service_response", "status": 503, "sent": 1}
        else:
            assert invalid.get("dispatched") is False and invalid["sent"] == 0, invalid
        assert outbox(h, intent)[0] == "uncertain" and relays(h, "send_recorded") == []
        await_due(h)
        result = h.drive({"operation": "dispatch", "transport": "deliver"})
        assert result["dispatched"] is True
        state, attempt = outbox(h, intent)
        assert state == "recorded" and attempt >= 2
        assert len(relays(h, "send_recorded")) == 1
        assert h.value("SELECT outbox FROM control.delivery_usage") == held - 1


def test_d3_fenced_old_holder_cannot_record() -> None:
    with _harness("delivery_dispatch_fenced") as h:
        intent = processed_with_one_intent(h)
        result = h.drive({"operation": "dispatch_fenced"})
        assert result["sent"] == 1 and result.get("oldError") == "coordinator_fenced", result
        assert outbox(h, intent) == ("uncertain", 1)
        assert relays(h, "send_recorded") == []


def test_d5_expired_or_quarantined_intent_is_never_selected() -> None:
    with _harness("delivery_dispatch_denied") as h:
        intent = processed_with_one_intent(h)
        with h.operator.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO control.retention_quarantine(kind,record_key,reason) "
                    "VALUES ('delivery',:key,'unbound_legacy_content')"
                ),
                {"key": intent},
            )
        quarantined = h.drive({"operation": "dispatch"})
        assert quarantined["dispatched"] is False and quarantined["sent"] == 0
        with h.operator.begin() as connection:
            connection.execute(text("DELETE FROM control.retention_quarantine"))
            connection.execute(text("UPDATE control.retention_policy SET history_seconds=1"))
        time.sleep(1.1)
        expired = h.drive({"operation": "dispatch"})
        assert expired["dispatched"] is False and expired["sent"] == 0
        assert outbox(h, intent) == ("pending", 0)
        assert relays(h, "send_claimed") == []


# -- X3: ambiguous sends at source loss --------------------------------------------


def test_x3_restore_keeps_an_ambiguous_send_uncertain_and_covers_nothing() -> None:
    from tests.integration.record_removal_fixtures import all_records
    from tools.recovery_journal_records_fixture import read_restore_prefix

    with _harness("delivery_source_loss") as h:
        processed_with_one_intent(h)
        assert h.drive({"operation": "dispatch", "transport": "lost_reply"})["lostReply"] is True
        prefix = all_records(h.journal)
        replay = read_restore_prefix(h.journal)
        assert replay["records"] == prefix
        assert replay["checkpoint"]["coverageScopes"] == []
        (claimed,) = records(h, "send_claimed")
        assert claimed["after"]["state"] == "uncertain" and claimed["after"]["queue"]["delta"] == 0
        assert records(h, "send_recorded") == []
        assert PAYLOAD not in json.dumps(prefix) and "requestId" not in json.dumps(prefix)


# -- X1: adoption of rows committed before delivery enrollment ---------------------


def test_x1_legacy_rows_are_adopted_once_then_processed_and_dispatched() -> None:
    from mycelial.services.operator import register_event_source

    with _harness("delivery_x1_adopt") as h:
        register_event_source(
            h.operator, h.principal, "legacy-source", "changed", "1", {"const": PAYLOAD}
        )

        def legacy_event() -> UUID:
            # A source process without a producer profile commits the row
            # before delivery enrollment: no relay and no gap exists for it.
            event = {
                "sourceId": "legacy-source",
                "eventId": str(uuid4()),
                "typeRef": {"name": "changed", "version": "1"},
                "payload": PAYLOAD,
            }
            receipt = h.call({"operation": "receive_event", "event": event, "omitProfile": True})
            assert "error" not in receipt, receipt
            return UUID(receipt["receiptId"])

        first, second = legacy_event(), legacy_event()
        planned = intents(h, 1)
        intent = str(planned[0]["intentId"])
        # The legacy (uncaptured) coordinator processes the first event and
        # enqueues one outbox intent; still no delivery record exists.
        legacy = h.drive({"operation": "process", "intents": planned, "omitProfile": True})
        assert legacy == {"processed": True, "sent": 0, "handlerRuns": 1}, legacy
        assert h.value("SELECT count(*) FROM control.recovery_delivery_changes") == 0
        # Guard: an unadopted legacy row is never dispatched (or processed).
        blocked = h.drive({"operation": "dispatch", "transport": "deliver"})
        assert blocked == {"error": "journal_capture_pending", "status": 503, "sent": 0}
        assert outbox(h, intent) == ("pending", 0)
        # N: one bounded sweep adopts both inbox rows and the outbox row from
        # their current SQL facts, without rerunning or sending anything.
        adopted = h.drive({"operation": "adopt"})
        assert adopted == {"adopted": 3, "sent": 0, "handlerRuns": 1}, adopted
        adoptions = {
            (str(family), str(row), bool(published))
            for family, row, published in h.rows(
                "SELECT family,row_id,terminal_receipt IS NOT NULL "
                "FROM control.recovery_delivery_changes "
                "WHERE capsule->'plan'->>'operation'='delivery_adopted'"
            )
        }
        assert adoptions == {
            ("inbox", str(first), True),
            ("inbox", str(second), True),
            ("outbox", intent, True),
        }
        # R: a restarted sweep (a fresh process) finds nothing left to adopt.
        assert h.drive({"operation": "adopt"})["adopted"] == 0
        # The adopted pending event is processed once, the adopted intent is
        # dispatched once and recorded; the legacy-processed row is not rerun.
        processed = h.drive({"operation": "process"})
        assert processed == {"processed": True, "sent": 0, "handlerRuns": 2}, processed
        assert [tuple(r) for r in relays(h, "inbox_processed")] == [(second, True)]
        dispatched = h.drive({"operation": "dispatch", "transport": "deliver"})
        assert dispatched == {"dispatched": True, "sent": 1, "handlerRuns": 2}, dispatched
        assert outbox(h, intent) == ("recorded", 1)
        assert [r[1] for r in relays(h, "send_recorded")] == [True]
        assert len(records(h, "delivery_adopted")) == 3
        assert PAYLOAD not in json.dumps(records(h, "delivery_adopted"))


def test_x1_source_exit_in_the_middle_of_a_sweep_adopts_each_row_once() -> None:
    from mycelial.services.operator import register_event_source
    from mycelial.services.recovery_delivery_changes import (
        MAX_ADOPTION_BATCH,
        MAX_ADOPTION_PAGES,
    )

    sweep = MAX_ADOPTION_BATCH * MAX_ADOPTION_PAGES // 2
    count = MAX_ADOPTION_BATCH + sweep + 3
    # Each open adoption reserves about 1.06 MiB of custody, and one page opens 16 of them.
    with _harness("delivery_x1_restart", custody_bytes=67108864) as h:
        register_event_source(
            h.operator, h.principal, "legacy-source", "changed", "1", {"const": PAYLOAD}
        )
        event = {
            "sourceId": "legacy-source",
            "typeRef": {"name": "changed", "version": "1"},
            "payload": PAYLOAD,
        }
        received: list[str] = []
        # One call of the fixture may take 30 seconds.
        for size in (count - count // 3 * 2, count // 3, count // 3):
            events = [event | {"eventId": str(uuid4())} for _ in range(size)]
            received += h.call(
                {"operation": "receive_events", "events": events, "omitProfile": True}
            )["receiptIds"]
        assert len(set(received)) == count
        usage = h.rows("SELECT inbox,outbox FROM control.delivery_usage")
        exited = h.drive({"operation": "adopt", "interruptBeforeTerminal": "delivery_adopted"})
        assert exited == {"interruptedBeforeTerminal": "delivery_adopted"}
        # The first page is committed, and no row of it has its signed end.
        first = relays(h, "delivery_adopted")
        assert len(first) == MAX_ADOPTION_BATCH
        assert not any(published for _, published in first)
        # A new process starts from the beginning. It does not adopt the first page again.
        assert h.drive({"operation": "adopt"})["adopted"] == sweep
        assert h.drive({"operation": "adopt"})["adopted"] == 3
        assert h.drive({"operation": "adopt"})["adopted"] == 0
        assert h.drive({"operation": "publish_due"})["published"] is True
        adopted = relays(h, "delivery_adopted")
        assert all(published for _, published in adopted)
        assert sorted(str(row) for row, _ in adopted) == sorted(received)
        assert len(records(h, "delivery_adopted")) == count
        # Adoption moves no queue counter.
        assert h.rows("SELECT inbox,outbox FROM control.delivery_usage") == usage


# -- Least privilege on delivery evidence (decision 22) ----------------------------


def test_runtime_role_with_update_on_relay_identity_is_refused_by_check_ready() -> None:
    from psycopg import sql

    from mycelial.services.database import DatabasePools
    from mycelial.services.settings import ServiceFault
    from mycelial.services.store import ControlStore

    with _harness("delivery_privilege_probe") as h:
        pools = DatabasePools(h.settings.database, "agent")
        store = ControlStore(pools, h.settings)
        grant = sql.SQL("GRANT UPDATE(row_id) ON control.recovery_delivery_changes TO {}").format(
            sql.Identifier(h.settings.database.role)
        )
        revoke = sql.SQL(
            "REVOKE UPDATE(row_id) ON control.recovery_delivery_changes FROM {}"
        ).format(sql.Identifier(h.settings.database.role))
        try:
            store.check_ready()
            with h.operator.begin() as connection:
                connection.exec_driver_sql(grant.as_string(None))
            # Only ``terminal_receipt`` may be updated; any other relay column
            # (here the SQL row identity) fails the evidence grant probe, which
            # ``check_ready`` reports with the other relay grants.
            with pytest.raises(ServiceFault, match="runtime_database_grants_missing"):
                store.check_ready()
        finally:
            with h.operator.begin() as connection:
                connection.exec_driver_sql(revoke.as_string(None))
            pools.close()
        store = ControlStore(DatabasePools(h.settings.database, "agent"), h.settings)
        try:
            store.check_ready()
        finally:
            store.pools.close()
