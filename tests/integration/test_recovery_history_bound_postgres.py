"""Exercise actual installed inbox/outbox history with preplanned SQL-only handlers."""

from __future__ import annotations

import json
import os
import platform
import time
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from mycelial.services.operator import register_event_source
from tests.integration.record_removal_fixtures import erase_captured_records
from tests.integration.test_delivery_postgres import message
from tests.integration.test_recovery_consent_postgres import _Harness, _harness
from tools.recovery_journal_records_fixture import read_restore_prefix

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_HISTORY_BOUND_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed history SDK, TLS PostgreSQL, and separate custody",
    ),
]


def _event(h: _Harness) -> dict[str, Any]:
    with h.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:event:publish') "
                "WHERE principal_id=:principal"
            ),
            {"principal": h.principal},
        )
    register_event_source(
        h.operator,
        h.principal,
        "history-source",
        "changed",
        "1",
        {"const": "operator-selected-signal"},
    )
    return {
        "sourceId": "history-source",
        "eventId": str(uuid4()),
        "typeRef": {"name": "changed", "version": "1"},
        "payload": "operator-selected-signal",
    }


def _release(h: _Harness) -> None:
    with h.operator.begin() as connection:
        connection.execute(text("UPDATE control.coordinator SET expires_at='-infinity'"))


def test_event_ingest_requires_publication_but_expiry_needs_no_custody() -> None:
    with _harness("history_ingest_publication", captured_policy=False) as h:
        event = _event(h)
        with h.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET scopes=array_append(scopes,'owner:goal:manage') "
                    "WHERE principal_id=:id"
                ),
                {"id": h.principal},
            )
        assert h.call(
            {
                "operation": "receive_event",
                "event": event,
                "interruptBeforeTerminal": True,
                "interruptKind": "inbox",
            }
        ) == {"interruptedBeforeTerminal": True}
        assert h.call({"operation": "ingest_event"}).get("status") == 503
        with h.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT state FROM control.inbox")).scalar_one()
                == "pending"
            )
            connection.execute(text("UPDATE control.retention_policy SET history_seconds=1"))
        time.sleep(1.1)
        h.journal.pause_custodian()
        try:
            assert h.call({"operation": "ingest_event", "omitProfile": True}) == {"processed": True}
        finally:
            h.journal.resume_custodian()


def test_inbox_outbox_actual_first_bounds_and_source_loss() -> None:
    with _harness("history_delivery_loss", captured_policy=False) as h:
        event = _event(h)
        receipt = h.call({"operation": "receive_event", "event": event})
        assert receipt.get("processingState") == "pending", receipt
        before = h.records()
        assert h.call({"operation": "receive_event", "event": event}) == receipt
        assert h.records() == before
        outgoing = message(h.settings.instance_id, h.settings.network_id)
        request = {"operation": "process_event", "intentId": str(uuid4()), "message": outgoing}
        assert h.call(request) == {"processed": True}
        after = h.records()
        assert event["payload"] not in json.dumps(after)
        with h.operator.begin() as connection:
            first = connection.execute(
                text(
                    "SELECT record_kind,bound_plan,completion "
                    "FROM control.recovery_retention_records "
                    "ORDER BY record_kind"
                )
            ).all()
            assert [row.record_kind for row in first] == ["inbox", "outbox"]
            assert all(row.bound_plan == row.completion["boundPlan"] for row in first)
            assert (
                connection.execute(
                    text("SELECT cleaned FROM control.retention_health WHERE singleton")
                ).scalar_one()
                == 1
            )
        _release(h)
        assert h.call({"operation": "dispatch_outbox"}) == {"dispatched": True}
        after = h.records()
        if os.environ.get("MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION") == "1":
            after = erase_captured_records(
                h.journal,
                h.volume,
                h.operator,
                principal=str(h.principal),
                expected={"inbox", "outbox"},
            )
        h.operator.dispose()
        h.source.destroy_database_volume()
        restored = read_restore_prefix(h.journal)
        assert restored["records"] == after
        assert any(entry["record"]["scopes"] == ["fencing"] for entry in restored["records"])
        assert restored["checkpoint"]["coverageScopes"] == []
        captured = [
            entry
            for entry in restored["records"]
            if entry["record"]["data"].get("kind") == "first_retention_bound"
        ]
        assert {
            entry["record"]["data"]["boundPlan"]["recordRef"]["recordKind"] for entry in captured
        } == {"inbox", "outbox"}


def test_unplanned_handler_rolls_back_and_pending_outbox_never_dispatches() -> None:
    with _harness("history_delivery_faults", captured_policy=False) as h:
        event = _event(h)
        assert "error" not in h.call({"operation": "receive_event", "event": event})
        outgoing = message(h.settings.instance_id, h.settings.network_id)
        request = {"operation": "process_event", "intentId": str(uuid4()), "message": outgoing}
        assert h.call(request | {"unplanned": True}).get("status") == 503
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT cleaned FROM control.retention_health WHERE singleton")
                ).scalar_one()
                == 0
            )
            assert connection.execute(text("SELECT count(*) FROM control.outbox")).scalar_one() == 0
        _release(h)
        assert h.call(request | {"interruptBeforeTerminal": True, "interruptKind": "outbox"}) == {
            "interruptedBeforeTerminal": True
        }
        _release(h)
        assert h.call({"operation": "dispatch_outbox"}) == {
            "error": "journal_capture_pending",
            "status": 503,
        }
        assert h.call({"operation": "publish_first_bounds"}) == {"pending": False}
        _release(h)
        assert h.call({"operation": "dispatch_outbox"}) == {"dispatched": True}
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT cleaned FROM control.retention_health WHERE singleton")
                ).scalar_one()
                == 1
            )


def test_inbox_custody_failure_and_sql_abort_preserve_the_first_proposal() -> None:
    with _harness("history_inbox_failure", captured_policy=False) as h:
        event = _event(h)
        request = {"operation": "receive_event", "event": event}
        h.journal.pause_custodian()
        try:
            assert h.call(request).get("status") == 503
        finally:
            h.journal.resume_custodian()
        with h.operator.begin() as connection:
            first = connection.execute(
                text(
                    "SELECT bound_plan FROM control.recovery_retention_records "
                    "WHERE record_kind='inbox'"
                )
            ).scalar_one()
            connection.execute(
                text("""
                CREATE FUNCTION control.abort_inbox_fixture() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'fixture_abort'; END $$;
                CREATE TRIGGER abort_inbox_fixture BEFORE INSERT ON control.inbox
                    FOR EACH ROW EXECUTE FUNCTION control.abort_inbox_fixture();
            """)
            )
        assert h.call(request).get("status") == 503
        with h.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM payload.deliveries")).scalar_one()
                == 0
            )
            connection.execute(text("DROP TRIGGER abort_inbox_fixture ON control.inbox"))
        assert h.call(request).get("processingState") == "pending"
        with h.operator.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT bound_plan FROM control.recovery_retention_records "
                        "WHERE record_kind='inbox'"
                    )
                ).scalar_one()
                == first
            )
        assert h.call(request | {"omitProfile": True}).get("status") == 503
