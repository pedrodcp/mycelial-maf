"""Capture genuine source generation transitions before acknowledging fresh authority."""

from __future__ import annotations

import hashlib
import os
import platform
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import UUID

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.services.database import create_pool
from tools.recovery_capture_fixture import acquire_as_producer, source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.service_fixture import ServiceFixture

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CAPTURE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed source SDK, private TLS PG and distinct-UID custody",
    ),
]


def test_coordinator_acquire_requires_independent_intent_and_terminal_custody() -> None:
    """Unavailable custody denies source mutation; acknowledged custody permits one fence."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    try:
        fixture = ServiceFixture.start()
        assert isinstance(fixture, ServiceFixture)
        settings, migrator = fixture.provision(
            "capture_acquire",
            agent=UUID(journal.authority_id).int,
            network=UUID("00000000-0000-4000-8000-000000000001").int,
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            before = dict(
                connection.execute(
                    text(
                        "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                        "FROM control.coordinator WHERE singleton"
                    )
                )
                .mappings()
                .one()
            )
        with source_profile(journal, settings) as volume:
            denied = acquire_as_producer(journal, volume)
            assert denied == {"error": "journal_unavailable", "generation": 0}
            with operator.begin() as connection:
                unchanged = dict(
                    connection.execute(
                        text(
                            "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
            assert unchanged == before
            journal.start_custodian()
            accepted = acquire_as_producer(journal, volume)
            assert accepted["acquired"] is True and accepted["fenced"] is True
            with operator.begin() as connection:
                after = dict(
                    connection.execute(
                        text(
                            "SELECT singleton,holder,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
                transaction = str(
                    connection.execute(
                        text("SELECT transaction_id FROM control.recovery_journal_outbox")
                    ).scalar_one()
                )
            assert after["generation"] == before["generation"] + 1 == accepted["generation"]
            assert str(after["holder"]) == accepted["holder"]
            captured = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert captured["state"] == "committed"
            intent, terminal = captured["intentReceipt"], captured["terminalReceipt"]
            expected_binding = hashlib.sha256(
                rfc8785.dumps(
                    {
                        "kind": "coordinator_fenced",
                        "beforeGeneration": before["generation"],
                        "afterGeneration": after["generation"],
                        "holderId": accepted["holder"],
                    }
                )
            ).hexdigest()
            assert intent["bindingSha256"] == terminal["bindingSha256"] == expected_binding
            assert intent["phase"] == "intent" and terminal["phase"] == "commit"
            assert intent["sequence"] < terminal["sequence"]
            assert terminal["authorityRef"] == {"kind": "agent", "id": journal.authority_id}
            checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert checkpoint["unresolvedCount"] == 0
            assert checkpoint["coverageScopes"] == []
    finally:
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()


def test_committed_source_replays_exact_terminal_after_custody_failure() -> None:
    """A genuine stopped custodian denies acknowledgement after source SQL commits."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    gate = None
    gate_key = 73203101
    try:
        fixture = ServiceFixture.start()
        assert isinstance(fixture, ServiceFixture)
        settings, migrator = fixture.provision(
            "capture_terminal",
            agent=UUID(journal.authority_id).int,
            network=UUID("00000000-0000-4000-8000-000000000001").int,
        )
        operator = create_pool(migrator, 3, control=False)
        with operator.begin() as connection:
            connection.execute(
                text("""
                CREATE FUNCTION control.capture_fault_gate() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                    PERFORM pg_advisory_xact_lock(73203101);
                    RETURN NEW;
                END $$;
                CREATE TRIGGER capture_terminal_fault AFTER INSERT
                    ON control.recovery_journal_outbox FOR EACH ROW
                    EXECUTE FUNCTION control.capture_fault_gate();
            """)
            )
        gate = operator.connect().execution_options(isolation_level="AUTOCOMMIT")
        gate.execute(text("SELECT pg_advisory_lock(:key)"), {"key": gate_key})
        journal.start_custodian()
        with source_profile(journal, settings) as volume:
            with ThreadPoolExecutor(max_workers=1) as executor:
                attempt = executor.submit(acquire_as_producer, journal, volume, gated=True)
                try:
                    deadline = time.monotonic() + 10
                    blocked = None
                    while time.monotonic() < deadline:
                        with operator.begin() as connection:
                            blocked = connection.execute(
                                text(
                                    "SELECT a.pid FROM pg_locks l JOIN pg_stat_activity a "
                                    "ON a.pid=l.pid WHERE l.locktype='advisory' "
                                    "AND l.objid=:key AND NOT l.granted AND a.usename=:role"
                                ),
                                {"key": gate_key, "role": settings.database.role},
                            ).scalar_one_or_none()
                        if blocked is not None:
                            break
                        if attempt.done():
                            pytest.fail("source exited before the observed SQL fault gate")
                        time.sleep(0.02)
                    assert blocked is not None, "source did not reach the SQL fault gate"
                    pending = journal.sdk(
                        "checkpoint", role="reader", challenge=secrets.token_hex(32)
                    )
                    assert pending["unresolvedCount"] == 1
                    assert pending["coverageScopes"] == []
                    journal.stop_custodian()
                finally:
                    gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
                failed = attempt.result(timeout=20)
            assert failed == {"error": "journal_unavailable", "generation": 0}
            with operator.begin() as connection:
                source = dict(
                    connection.execute(
                        text(
                            "SELECT holder::text,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
                relay = dict(
                    connection.execute(
                        text(
                            "SELECT transaction_id,intent_receipt,capsule,terminal_receipt "
                            "FROM control.recovery_journal_outbox"
                        )
                    )
                    .mappings()
                    .one()
                )
            assert source["generation"] == 1
            assert relay["terminal_receipt"] is None
            transaction = str(relay["transaction_id"])
            assert relay["capsule"]["beforeGeneration"] == 0
            assert relay["capsule"]["afterGeneration"] == 1
            assert relay["capsule"]["holderId"] == source["holder"]
            journal.start_custodian()
            recovered_pending = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert recovered_pending["state"] == "pending"
            assert recovered_pending["intentReceipt"] == relay["intent_receipt"]
            retried = acquire_as_producer(journal, volume)
            assert "error" not in retried
            # Acquire may legitimately create a *new*, independently bound fence
            # if the old ten-second lease expired during the real fault/restart.
            committed = journal.sdk("transaction", role="reader", transactionId=transaction)
            assert committed["state"] == "committed"
            assert committed["intentReceipt"] == relay["intent_receipt"]
            assert (
                committed["terminalReceipt"]["bindingSha256"]
                == relay["intent_receipt"]["bindingSha256"]
            )
            with operator.begin() as connection:
                unchanged = dict(
                    connection.execute(
                        text(
                            "SELECT holder::text,generation,expires_at::text AS expires_at "
                            "FROM control.coordinator WHERE singleton"
                        )
                    )
                    .mappings()
                    .one()
                )
                rows = (
                    connection.execute(
                        text(
                            "SELECT transaction_id,intent_receipt,capsule,terminal_receipt "
                            "FROM control.recovery_journal_outbox"
                        )
                    )
                    .mappings()
                    .all()
                )
            original = next(row for row in rows if row["transaction_id"] == relay["transaction_id"])
            assert original["intent_receipt"] == relay["intent_receipt"]
            assert original["capsule"] == relay["capsule"]
            assert original["terminal_receipt"] == committed["terminalReceipt"]
            if retried["acquired"]:
                assert retried["fenced"] is True and retried["generation"] == 2
                assert unchanged["generation"] == 2
                assert unchanged["holder"] == retried["holder"]
                assert len(rows) == 2
                fresh = next(
                    row for row in rows if row["transaction_id"] != relay["transaction_id"]
                )
                expected = {
                    "kind": "coordinator_fenced",
                    "beforeGeneration": 1,
                    "afterGeneration": 2,
                    "holderId": retried["holder"],
                }
                fresh_binding = hashlib.sha256(rfc8785.dumps(expected)).hexdigest()
                independent = journal.sdk(
                    "transaction", role="reader", transactionId=str(fresh["transaction_id"])
                )
                assert independent["state"] == "committed"
                assert independent["intentReceipt"] == fresh["intent_receipt"]
                assert independent["terminalReceipt"] == fresh["terminal_receipt"]
                assert fresh["capsule"] == {
                    **expected,
                    "intentHash": fresh["intent_receipt"]["recordHash"],
                }
                assert fresh["intent_receipt"]["bindingSha256"] == fresh_binding
                assert fresh_binding != relay["intent_receipt"]["bindingSha256"]
                assert fresh["terminal_receipt"]["bindingSha256"] == fresh_binding
            else:
                assert retried["generation"] == 0 and retried["fenced"] is False
                assert unchanged == source and len(rows) == 1
            checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert checkpoint["unresolvedCount"] == 0 and checkpoint["coverageScopes"] == []
    finally:
        if gate is not None:
            try:
                gate.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": gate_key})
            finally:
                gate.close()
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()
