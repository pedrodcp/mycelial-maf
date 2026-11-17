"""Capture genuine source generation transitions before acknowledging fresh authority.

These installed SDK cases use actual PostgreSQL/TLS and independently registered
Unix identities. They do not exercise OIDC or need a running identity provider.
"""

from __future__ import annotations

import hashlib
import os
import platform
import secrets
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.services.database import create_pool
from tools.recovery_capture_fixture import acquire_as_producer, source_profile
from tools.recovery_journal_fixture import RecoveryJournalFixture
from tools.recovery_journal_records_fixture import read_record_page
from tools.restore_drill_fixture import RestoreDrillDatabase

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
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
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


@pytest.mark.parametrize(
    "corrupt_terminal,legacy_history",
    [
        (False, False),
        (True, False),
        pytest.param(
            True,
            True,
            marks=pytest.mark.skipif(
                not os.environ.get("MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE"),
                reason="requires genuine pre-fix b9ac054 image for upgrade history",
            ),
        ),
    ],
)
def test_committed_source_replays_exact_terminal_after_custody_failure(
    corrupt_terminal: bool,
    legacy_history: bool,
) -> None:
    """A genuine stopped custodian denies acknowledgement after source SQL commits."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    gate = None
    gate_key = 73203101
    try:
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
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
            if corrupt_terminal:
                # Observe actual lease expiry; never rewrite its clock or infer
                # that the older independently pending transition was aborted.
                def wait_for_actual_expiry() -> None:
                    deadline = time.monotonic() + 15
                    while True:
                        with operator.begin() as connection:
                            elapsed = connection.execute(
                                text(
                                    "SELECT expires_at<=clock_timestamp() "
                                    "FROM control.coordinator WHERE singleton"
                                )
                            ).scalar_one()
                        if elapsed:
                            break
                        assert time.monotonic() < deadline, "source lease did not actually expire"
                        time.sleep(0.02)

                wait_for_actual_expiry()
                if legacy_history:
                    # Create the pre-fix history through the actual installed
                    # old runtime, never synthetic receipts or SQL after-images.
                    previous = acquire_as_producer(
                        journal,
                        volume,
                        corrupt_terminal_receipt=True,
                        image=os.environ["MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE"],
                    )
                    assert previous["acquired"] is True and previous["generation"] == 2
                    assert previous["fenced"] is True
                    wait_for_actual_expiry()
                rejected = acquire_as_producer(
                    journal, volume, corrupt_terminal_receipt=not legacy_history
                )
                assert rejected == {"error": "journal_identity_mismatch", "generation": 0}, (
                    "unsigned local progress was accepted by the coordinator barrier",
                    rejected,
                )
                assert (
                    journal.sdk("transaction", role="reader", transactionId=transaction)
                    == recovered_pending
                )
                if legacy_history:
                    # The authentic old holder/generation is supplied, but no
                    # process-local lease validity is invented in this reader.
                    fenced = acquire_as_producer(
                        journal, volume, fence=(previous["holder"], previous["generation"])
                    )
                    assert fenced == {"error": "journal_identity_mismatch", "generation": 2}
                with operator.begin() as connection:
                    assert connection.execute(
                        text("SELECT generation FROM control.coordinator WHERE singleton")
                    ).scalar_one() == (2 if legacy_history else 1)
                return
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


def test_first_fence_intent_prevents_profile_omission_before_sql() -> None:
    """A source restart cannot acquire uncaptured authority after its first reserved intent."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    try:
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
        settings, migrator = fixture.provision(
            "first_fence_omission",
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
        assert before["generation"] == 0
        journal.start_custodian()
        with source_profile(journal, settings) as volume:
            interrupted = acquire_as_producer(journal, volume, interrupt_after_intent=True)
            assert interrupted == {"interruptedAfterIntent": True}
            records = read_record_page(journal, after_sequence=0, limit=64)["records"]
            intents = [
                entry
                for entry in records
                if entry["record"]["phase"] == "intent"
                and entry["record"]["scopes"] == ["fencing"]
                and entry["record"]["producerServiceId"] == journal.producer_service_id
            ]
            assert len(intents) == 1
            intent = intents[0]
            pending = journal.sdk(
                "transaction", role="reader", transactionId=intent["record"]["transactionId"]
            )
            assert pending["state"] == "pending" and pending["terminalReceipt"] is None
            assert pending["intentReceipt"]["recordHash"] == intent["recordHash"]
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
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.recovery_journal_outbox")
                    ).scalar_one()
                    == 0
                )
            assert unchanged == before
            # A genuinely new runtime process uses the same database credential
            # but explicitly omits its protected journal profile. The old intent
            # must survive, and no legacy generation may be acquired or renewed.
            omitted = acquire_as_producer(journal, volume, omit_profile=True)
            assert omitted == {"error": "journal_profile_required", "generation": 0}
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
                assert (
                    connection.execute(
                        text("SELECT count(*) FROM control.recovery_journal_outbox")
                    ).scalar_one()
                    == 0
                )
            assert after == before
            assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
            assert (
                journal.sdk(
                    "transaction", role="reader", transactionId=intent["record"]["transactionId"]
                )
                == pending
            )
            checkpoint = journal.sdk("checkpoint", role="reader", challenge=secrets.token_hex(32))
            assert checkpoint["unresolvedCount"] == 1
            assert checkpoint["completeThrough"] < pending["intentReceipt"]["sequence"]
            assert checkpoint["coverageScopes"] == []
            # A later profiled process has a different holder and may reserve a
            # separate fence. This orphan remains uncertain, never a fake abort.
    finally:
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()


def test_fencing_rejects_settings_that_relabel_another_actual_database() -> None:
    """Matching journal/settings authority cannot relabel a different live source DB."""
    journal = RecoveryJournalFixture.start()
    fixture = None
    operator = None
    try:
        fixture = RestoreDrillDatabase.start()
        assert isinstance(fixture, RestoreDrillDatabase)
        actual_agent = uuid4()
        assert str(actual_agent) != journal.authority_id
        settings, migrator = fixture.provision(
            "fence_source_binding",
            owner=uuid4().int,
            agent=actual_agent.int,
            network=uuid4().int,
        )
        operator = create_pool(migrator, 1, control=False)
        with operator.begin() as connection:
            actual = connection.execute(
                text(
                    "SELECT kind,instance_id::text,owner_id::text,network_id::text "
                    "FROM control.instance WHERE singleton"
                )
            ).one()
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
            quota = connection.execute(
                text(
                    "SELECT control_bytes,payload_bytes FROM control.storage_usage WHERE singleton"
                )
            ).one()
        assert actual == ("agent", str(actual_agent), settings.owner_id, settings.network_id)
        assert before["generation"] == 0
        # Only the configured instance ID is forged. The real B database,
        # credential, owner and network stay intact, while this profile names A.
        forged = settings.model_copy(update={"instance_id": journal.authority_id})
        assert forged.database == settings.database
        assert forged.owner_id == settings.owner_id and forged.network_id == settings.network_id
        journal.start_custodian()
        records = read_record_page(journal, after_sequence=0, limit=64)["records"]
        with source_profile(journal, forged) as volume:
            denied = acquire_as_producer(journal, volume)
        assert denied == {"error": "journal_identity_mismatch", "generation": 0}
        with operator.begin() as connection:
            unchanged_actual = connection.execute(
                text(
                    "SELECT kind,instance_id::text,owner_id::text,network_id::text "
                    "FROM control.instance WHERE singleton"
                )
            ).one()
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
            after_quota = connection.execute(
                text(
                    "SELECT control_bytes,payload_bytes FROM control.storage_usage WHERE singleton"
                )
            ).one()
            enrolled, relayed = connection.execute(
                text(
                    "SELECT (SELECT count(*) FROM control.recovery_capture_enrollment),"
                    "(SELECT count(*) FROM control.recovery_journal_outbox)"
                )
            ).one()
        assert unchanged_actual == actual
        assert after == before and after_quota == quota
        assert enrolled == relayed == 0
        assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    finally:
        if operator is not None:
            operator.dispose()
        if fixture is not None:
            fixture.close()
        journal.close()
