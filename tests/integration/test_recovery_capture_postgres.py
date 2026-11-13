"""Capture genuine source generation transitions before acknowledging fresh authority."""

from __future__ import annotations

import hashlib
import os
import platform
import secrets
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
