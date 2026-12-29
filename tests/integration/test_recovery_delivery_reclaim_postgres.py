"""Delete only the delivery relays that nothing needs any more (ticket 62 WP1).

The source cases drive the installed coordinator and the registered relay
families against real TLS PostgreSQL and independent custody. The peer case
uses the running service: its own reclaim loop frees the relays, and the peer
then repeats its messages through the public API.
"""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError

from mycelial.services.database import create_pool
from mycelial.services.operator import register_event_source
from mycelial.services.settings import ServiceFault
from tests.integration.test_recovery_delivery_coordinator_postgres import (
    PAYLOAD,
    _Harness,
    _harness,
    await_due,
    intents,
    outbox,
)
from tests.integration.test_recovery_delivery_receive_postgres import (
    ACCOUNTED,
    _allow_delivery,
)
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    request_with_disclosure,
    wait_available,
)
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment

allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RELAY_RECLAIM_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires the installed source, TLS PostgreSQL and independent custody",
    ),
]
RELAY = 32_768
TOMBSTONE = 2_048
CONTROL_LIMIT = 124 * 1048576
RECLAIM = text("SELECT * FROM control.reclaim_relays('delivery_change',:keys,:hashes,:operation)")
SAVE = text(
    "INSERT INTO control.recovery_relay_reclaim_batch"
    "(operation,relay_kind,relay_keys,terminal_hashes) "
    "VALUES(:operation,'delivery_change',:keys,:hashes)"
)


@contextmanager
def _source(name: str) -> Iterator[_Harness]:
    """Start one source with one registered event type and both capture kinds."""
    with _harness(name) as h:
        register_event_source(
            h.operator, h.principal, "delivery-source", "changed", "1", {"const": PAYLOAD}
        )
        yield h


def _event() -> dict[str, Any]:
    return {
        "sourceId": "delivery-source",
        "eventId": str(uuid4()),
        "typeRef": {"name": "changed", "version": "1"},
        "payload": PAYLOAD,
    }


def _receive(h: _Harness, event: dict[str, Any]) -> dict[str, Any]:
    return h.call({"operation": "receive_event", "event": event, "captureAccounting": True})


def _drive(h: _Harness, operation: str, **values: Any) -> dict[str, Any]:
    result = h.drive({"operation": operation, "captureAccounting": True, **values})
    assert "error" not in result and "storageError" not in result, result
    return result


def _operations(h: _Harness, row: UUID | str) -> list[str]:
    """Return the operations that one row's remaining relays record."""
    return [
        str(item[0])
        for item in h.rows(
            "SELECT capsule->'plan'->>'operation' FROM control.recovery_delivery_changes "
            "WHERE row_id=CAST(:row AS uuid) ORDER BY ordinal",
            row=str(row),
        )
    ]


def _tombstoned(h: _Harness, row: UUID | str) -> bool:
    return bool(
        h.value(
            "SELECT count(*) FROM control.recovery_relay_tombstones "
            "WHERE relay_kind='delivery_change' AND row_key=CAST(:row AS uuid)",
            row=str(row),
        )
    )


def _refused(connection: Connection, statement: Any, values: dict[str, Any], reason: str) -> None:
    with pytest.raises(DBAPIError) as error, connection.begin_nested():
        connection.execute(statement, values)
    assert reason in str(error.value.orig)


def _batch(h: _Harness, row: UUID | str) -> dict[str, Any]:
    """Name every relay of one row exactly as custody confirmed it."""
    found = h.rows(
        "SELECT change_id,terminal_receipt->>'recordHash' FROM control.recovery_delivery_changes "
        "WHERE row_id=CAST(:row AS uuid) ORDER BY ordinal",
        row=str(row),
    )
    assert found and all(item[1] for item in found)
    return {
        "operation": uuid4(),
        "keys": [item[0] for item in found],
        "hashes": [item[1] for item in found],
    }


def test_closed_rows_leave_one_tombstone_and_open_rows_keep_their_head() -> None:
    """Reclaim frees finished work; its receipts and the open work still answer."""
    with _source("delivery_reclaim_normal") as h:
        first, second = _event(), _event()
        done, waiting = _receive(h, first), _receive(h, second)
        planned = intents(h, 2)
        assert _drive(h, "process", intents=planned)["processed"] is True
        assert _drive(h, "dispatch", transport="deliver")["dispatched"] is True
        sent = [item["intentId"] for item in planned if outbox(h, item["intentId"])[1] == 1]
        assert len(sent) == 1 and outbox(h, sent[0]) == ("recorded", 1)
        (unsent,) = [item["intentId"] for item in planned if item["intentId"] != sent[0]]
        # A lost reply leaves the second intent claimed: open, with one older relay.
        await_due(h)
        assert _drive(h, "dispatch", transport="lost_reply")["lostReply"] is True
        assert _operations(h, unsent) == ["intent_enqueued", "send_claimed"]
        before = h.value("SELECT control_bytes FROM control.storage_usage")

        _drive(h, "reclaim")

        assert _operations(h, done["receiptId"]) == [] and _tombstoned(h, done["receiptId"])
        assert _operations(h, sent[0]) == [] and _tombstoned(h, sent[0])
        assert _operations(h, waiting["receiptId"]) == ["receipt_recorded"]
        assert _operations(h, unsent) == ["send_claimed"]
        assert h.value("SELECT count(*) FROM control.recovery_relay_tombstones") == 2
        # Six relays go; two tombstones and one accounting relay are added. The
        # few superseded accounting relays wait for a full batch.
        after = h.value("SELECT control_bytes FROM control.storage_usage")
        assert after == before - 6 * RELAY + 2 * TOMBSTONE + RELAY

        # A repeated event returns its first receipt and records nothing again.
        assert _receive(h, first) == done
        assert _operations(h, done["receiptId"]) == []
        # The adoption sweep never reads a tombstoned row as an old, uncaptured one.
        assert _drive(h, "adopt")["adopted"] == 0
        # The open rows go on from the heads that stayed, and close later.
        assert _drive(h, "process")["processed"] is True
        await_due(h)
        assert _drive(h, "dispatch", transport="deliver")["dispatched"] is True
        _drive(h, "reclaim")
        assert _tombstoned(h, waiting["receiptId"]) and _tombstoned(h, unsent)
        assert h.value("SELECT count(*) FROM control.recovery_delivery_changes") == 0
        assert h.value("SELECT count(*) FROM control.recovery_delivery_gaps") == 0


def test_database_refuses_each_premature_delete_and_a_change_after_the_end() -> None:
    """The database checks each rule itself, also against the runtime role."""
    with _source("delivery_reclaim_refused") as h:
        done, waiting = _receive(h, _event()), _receive(h, _event())
        assert _drive(h, "process")["processed"] is True
        closed, still_open = _batch(h, done["receiptId"]), _batch(h, waiting["receiptId"])
        runtime = create_pool(h.settings.database, 1, control=False)
        try:
            partial = {
                "operation": uuid4(),
                "keys": closed["keys"][1:],
                "hashes": closed["hashes"][1:],
            }
            for batch in (still_open, partial):
                # An open head, and a closed head without its earlier relay.
                with runtime.begin() as connection:
                    connection.execute(SAVE, batch)
                    _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
                    connection.execute(text("DELETE FROM control.recovery_relay_reclaim_batch"))
            for spoil in (
                # A sticky gap: the relays are evidence for the later repair.
                "INSERT INTO control.recovery_delivery_gaps SELECT (jsonb_populate_record("
                "NULL::control.recovery_delivery_gaps,jsonb_build_object('family',family,"
                "'subject',subject,'row_id',row_id,'first_change_id',change_id))).* "
                "FROM control.recovery_delivery_changes WHERE change_id=:key",
                # Another relay of the same row that custody never confirmed.
                "UPDATE control.recovery_delivery_changes SET terminal_receipt=NULL "
                "WHERE change_id=:key",
            ):
                first = {
                    "operation": uuid4(),
                    "keys": closed["keys"][:1],
                    "hashes": closed["hashes"][:1],
                }
                with h.operator.begin() as connection:
                    nested = connection.begin_nested()
                    for table in ("changes", "gaps"):
                        connection.exec_driver_sql(
                            f"ALTER TABLE control.recovery_delivery_{table} DISABLE TRIGGER USER"
                        )
                    connection.execute(text(spoil), {"key": closed["keys"][1]})
                    for table in ("changes", "gaps"):
                        connection.exec_driver_sql(
                            f"ALTER TABLE control.recovery_delivery_{table} ENABLE TRIGGER USER"
                        )
                    connection.execute(SAVE, first)
                    _refused(connection, RECLAIM, first, "premature_relay_reclaim")
                    nested.rollback()
            # A direct delete is refused for the runtime role and for the table owner.
            wipe = text("DELETE FROM control.recovery_delivery_changes")
            with runtime.begin() as connection:
                _refused(connection, wipe, {}, "permission denied")
            with h.operator.begin() as connection:
                _refused(connection, wipe, {}, "immutable_delivery_relay")
            copy = h.rows(
                "SELECT to_jsonb(c) FROM control.recovery_delivery_changes c WHERE change_id=:key",
                key=closed["keys"][1],
            )[0][0]
            _drive(h, "reclaim")
            assert _tombstoned(h, done["receiptId"])
            assert not _tombstoned(h, waiting["receiptId"])
            # The same relay can't come back after the row ended.
            with h.operator.begin() as connection:
                _refused(
                    connection,
                    text(
                        "INSERT INTO control.recovery_delivery_changes OVERRIDING SYSTEM VALUE "
                        "SELECT (jsonb_populate_record(NULL::control.recovery_delivery_changes,"
                        "CAST(:row AS jsonb))).*"
                    ),
                    {"row": json.dumps(copy)},
                    "closed_delivery_subject",
                )
        finally:
            runtime.dispose()


def test_full_storage_refuses_events_until_custody_confirms_a_reclaim() -> None:
    """The refusal ends only after a reclaim, and an outage frees nothing."""
    with _source("delivery_reclaim_full") as h:
        for _ in range(3):
            assert _receive(h, _event())["processingState"] == "pending"
        for _ in range(3):
            assert _drive(h, "process")["processed"] is True
        with h.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=:total"),
                {"total": CONTROL_LIMIT - 1024},
            )
        event = _event()
        assert _receive(h, event)["error"] == "rate_limited"
        h.journal.pause_custodian()
        try:
            stopped = h.drive({"operation": "reclaim", "captureAccounting": True})
        finally:
            h.journal.resume_custodian()
        assert stopped["error"] == "journal_unavailable", stopped
        assert h.value("SELECT count(*) FROM control.recovery_delivery_changes") == 6
        assert _receive(h, event)["error"] == "rate_limited"
        _drive(h, "reclaim")
        assert h.value("SELECT count(*) FROM control.recovery_delivery_changes") == 0
        assert _receive(h, event).get("processingState") == "pending"


def _deliver(e: WorkEnvironment, message: dict[str, Any], permission: UUID) -> Any:
    """Send one message, and repeat it if its online permission check became too old.

    The provider refuses with 403 when it needs over five seconds between that
    check and its commit. A small test machine is near this limit. The refusal
    writes no receipt, and the same message may be sent again. The provider also
    answers 503 while another record waits for its independent proof.
    """
    for _ in range(3):
        try:
            return wait_available(lambda: e.client.deliver(message, disclosure_receipt=permission))
        except ServiceFault as error:
            if error.code != "forbidden":
                raise
    return wait_available(lambda: e.client.deliver(message, disclosure_receipt=permission))


@pytest.mark.parametrize("work_environment", [ACCOUNTED | {"acceptance": 120}], indirect=True)
def test_running_service_refunds_the_peer_and_still_answers_its_old_messages(
    work_environment: WorkEnvironment,
) -> None:
    """A peer pays for its own messages until they end, and never for longer."""
    e = work_environment
    assert e.provider_journal is not None
    _allow_delivery(e.provider_journal)
    sent = []
    peers = set()
    for _ in range(4):
        # A missed input time closes its task and marks an accounting gap, which
        # refuses every later message. Keep that time after the end of this test.
        message, permission = request_with_disclosure(
            e, accept_seconds=60, input_seconds=150, complete_seconds=240
        )
        receipt = _deliver(e, message, permission)
        sent.append((message, permission, receipt))
        with e.operator.begin() as connection:
            peers |= set(
                connection.execute(
                    text(
                        "SELECT publisher_id FROM control.recovery_relay_charges "
                        "WHERE relay_kind='delivery_change' AND publisher_id IS NOT NULL"
                    )
                ).scalars()
            )
    # Every charge names the one agent that sent the messages.
    assert peers == {UUID(e.disclosure.case[0].fixture.agent_principal_id)}
    rows = [UUID(receipt["receiptId"]) for _, _, receipt in sent]
    deadline = time.monotonic() + 30
    while True:
        with e.operator.begin() as connection:
            relays, sealed, charged = connection.execute(
                text("""
                    SELECT (SELECT count(*) FROM control.recovery_delivery_changes
                            WHERE row_id=ANY(:rows)),
                        (SELECT count(*) FROM control.recovery_relay_tombstones
                            WHERE row_key=ANY(:rows)),
                        (SELECT count(*) FROM control.recovery_relay_charges
                            WHERE relay_kind='delivery_change' AND publisher_id IS NOT NULL)
                """),
                {"rows": rows},
            ).one()
        # One relay may wait: alone it frees less than its own accounting costs.
        if sealed >= 3 or time.monotonic() > deadline:
            break
        time.sleep(1)
    assert sealed >= 3 and relays == charged == 4 - sealed
    for message, permission, receipt in sent:
        assert _deliver(e, message, permission) == receipt
    with e.operator.begin() as connection:
        gaps = connection.execute(
            text("SELECT count(*) FROM control.recovery_delivery_gaps")
        ).scalar_one()
    assert gaps == 0
