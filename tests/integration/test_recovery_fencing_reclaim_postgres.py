"""Prove reclaim of old coordinator generations over real custody (ticket 62 WP5)."""

from __future__ import annotations

import os
import platform
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import text

from tests.integration import test_recovery_relay_reclaim_postgres as shared
from tests.integration.test_recovery_relay_reclaim_postgres import (
    RECLAIM,
    RELAY,
    SAVE,
    Source,
    _refused,
)

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_RELAY_RECLAIM_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed source SDK, TLS PostgreSQL and independent custody",
    ),
]
# This module gets its own database, custodian and source.
source = shared.source
FENCE = 8_192


def _kept(source: Source) -> list[int]:
    with source.operator.begin() as connection:
        return list(
            connection.execute(
                text(
                    "SELECT after_generation FROM control.recovery_journal_outbox "
                    "ORDER BY after_generation"
                )
            ).scalars()
        )


def test_reclaim_keeps_the_current_generation(source: Source) -> None:
    """Old generations go, their bytes come back, and the next holder still gets the lease."""
    generation = source.call("grow_fencing", count=34)["generation"]
    assert _kept(source) == list(range(1, generation + 1))
    before = source.state()
    assert source.call("reclaim_fencing") == {"reclaimed": True}
    after = source.state()
    assert _kept(source) == [generation]
    assert (after["pending"], after["gaps"], after["batch"]) == (0, 0, None)
    assert after["tombstones"] == before["tombstones"]
    added = after["relays"] - before["relays"]
    assert before["control"] - after["control"] == (generation - 1) * FENCE - added * RELAY
    # A new holder goes on from the generation that stayed, and a few leftovers wait.
    assert source.call("grow_fencing", count=2)["generation"] == generation + 2
    source.call("reclaim_fencing")
    assert _kept(source) == [generation, generation + 1, generation + 2]


@pytest.mark.parametrize(
    ("spoil", "allowed"),
    [
        ("SELECT CAST(:generation AS bigint)", True),
        (
            "UPDATE control.recovery_journal_outbox SET terminal_receipt=NULL "
            "WHERE after_generation>:generation",
            False,
        ),
        (
            "UPDATE control.recovery_journal_outbox SET terminal_receipt=NULL "
            "WHERE after_generation<:generation",
            False,
        ),
        ("UPDATE control.coordinator SET generation=:generation", False),
    ],
    ids=["none", "later-unpublished", "earlier-unpublished", "current"],
)
def test_the_database_keeps_a_needed_generation(source: Source, spoil: str, allowed: bool) -> None:
    """The delete step checks each rule itself; without a spoiled row it accepts."""
    generation = source.call("grow_fencing", count=3)["generation"] - 1
    with source.operator.begin() as connection:
        outer = connection.begin_nested()
        for table in ("recovery_journal_outbox", "coordinator"):
            connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
        connection.execute(text(spoil), {"generation": generation})
        for table in ("recovery_journal_outbox", "coordinator"):
            connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")
        batch = _batch(connection, generation)
        connection.execute(SAVE, batch)
        if allowed:
            released = connection.execute(RECLAIM, batch).all()
            assert [row[1] for row in released] == [FENCE]
        else:
            _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
        outer.rollback()


def test_the_latest_generation_is_never_deleted(source: Source) -> None:
    """Each lease check reads the newest generation, and no direct delete works."""
    generation = source.call("grow_fencing", count=2)["generation"]
    with source.operator.begin() as connection:
        batch = _batch(connection, generation)
        # The new trigger holds even for the table owner.
        delete = text("DELETE FROM control.recovery_journal_outbox")
        _refused(connection, delete, {}, "immutable_recovery_capture")
    with source.runtime.begin() as connection:
        connection.execute(SAVE, batch)
        _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
        connection.execute(text("DELETE FROM control.recovery_relay_reclaim_batch"))


def _batch(connection: Any, generation: int) -> dict[str, Any]:
    row = connection.execute(
        text("""
            SELECT transaction_id,terminal_receipt->>'recordHash' AS digest
            FROM control.recovery_journal_outbox WHERE after_generation=:generation
        """),
        {"generation": generation},
    ).one()
    return {
        "kind": "fencing",
        "keys": [row.transaction_id],
        "hashes": [row.digest],
        "operation": uuid4(),
    }
