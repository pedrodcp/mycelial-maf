"""Prove reclaim of the shared storage and publisher totals over real custody (ticket 62)."""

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
# A second module gets its own database, without the stand-in family.
source = shared.source
_PINNED = ("retention_health", "recovery_action_changes", "recovery_accounting_changes")


def _family(source: Source, family: str, subject: Any = None) -> list[Any]:
    """Return the accounting relay keys of one family in ordinal order."""
    with source.operator.begin() as connection:
        return list(
            connection.execute(
                text("""
                    SELECT change_id FROM control.recovery_accounting_changes
                    WHERE family=:family AND (CAST(:subject AS uuid) IS NULL OR subject=:subject)
                    ORDER BY ordinal
                """),
                {"family": family, "subject": subject},
            ).scalars()
        )


def _accounting_batch(source: Source, key: Any) -> dict[str, Any]:
    with source.operator.begin() as connection:
        digest = connection.execute(
            text("""
                SELECT terminal_receipt->>'recordHash'
                FROM control.recovery_accounting_changes WHERE change_id=:key
            """),
            {"key": key},
        ).scalar_one()
    return {
        "kind": "accounting_change",
        "keys": [key],
        "hashes": [digest],
        "operation": uuid4(),
    }


def test_accounting_reclaim_keeps_heads_and_exact_proof(source: Source) -> None:
    """Superseded totals go, each head stays, and custody still proves a deleted change."""
    peers = [source.peer(), source.peer()]
    for peer in peers:
        source.call("grow", count=10, publisher=peer)
    before = source.state()
    storage = _family(source, "storage_usage")
    heads = [storage[-1], *(_family(source, "publication_usage", peer)[-1] for peer in peers)]
    assert source.call("reclaim_accounting") == {"reclaimed": True}
    after = source.state()
    kept = {*_family(source, "storage_usage"), *_family(source, "publication_usage")}
    assert kept.issuperset(heads[1:]) and storage[0] not in kept
    assert (after["pending"], after["gaps"], after["batch"]) == (0, 0, None)
    # No quota subject ever closes, so nothing is sealed.
    assert after["tombstones"] == before["tombstones"]
    assert before["control"] - after["control"] == RELAY * (before["relays"] - after["relays"])
    assert before["control"] - after["control"] >= 32 * RELAY
    # A reader that needs a deleted relay asks custody; an unknown key stays refused.
    assert source.call("require", key=str(storage[0])) == {"proven": True}
    assert source.call("require", key=str(uuid4())) == {"error": "journal_capture_pending"}
    source.journal.stop_custodian()
    try:
        assert "error" in source.call("require", key=str(storage[0]))
    finally:
        source.journal.start_custodian()
    # Totals stay usable, and a few leftovers wait instead of looping.
    assert source.call("grow", count=2, publisher=peers[0]) == {"grown": 2}
    settled = source.state()
    source.call("reclaim_accounting")
    assert source.state() == settled


@pytest.mark.parametrize(
    "pin",
    [
        """
        UPDATE control.retention_health SET quota_frozen_id=:key,quota_frozen_bytes=1,
            quota_frozen_sha256=repeat('0',64)
        """,
        """
        INSERT INTO control.recovery_action_changes(change_id,family,subject,profile_sha256,
            capsule,intent_receipt)
        VALUES(gen_random_uuid(),'approvals',gen_random_uuid(),repeat('0',64),
            jsonb_build_object('quotaChangeId',CAST(:key AS text)),'{}')
        """,
        """
        INSERT INTO control.recovery_accounting_gaps(family,subject,first_change_id)
        SELECT family,subject,gen_random_uuid() FROM control.recovery_accounting_changes
        WHERE change_id=CAST(:key AS uuid)
        """,
        """
        UPDATE control.recovery_accounting_changes c SET family='goals'
        FROM control.recovery_accounting_changes k WHERE k.change_id=CAST(:key AS uuid)
            AND c.family=k.family AND c.subject=k.subject
        """,
        """
        UPDATE control.recovery_accounting_changes c SET terminal_receipt=NULL
        FROM control.recovery_accounting_changes k WHERE k.change_id=CAST(:key AS uuid)
            AND c.family=k.family AND c.subject=k.subject AND c.ordinal>k.ordinal
        """,
        """
        UPDATE control.recovery_accounting_changes c SET terminal_receipt=NULL
        FROM control.recovery_accounting_changes k WHERE k.change_id=CAST(:key AS uuid)
            AND c.family=k.family AND c.subject=k.subject AND c.ordinal<k.ordinal
        """,
    ],
    ids=["retention", "action", "gap", "goal-order", "later-unpublished", "earlier-unpublished"],
)
def test_the_database_keeps_a_named_accounting_relay(source: Source, pin: str) -> None:
    """The delete step checks each pin itself; the same relay may go without the pin."""
    source.call("grow", count=3)
    batch = _accounting_batch(source, source.superseded(2)[1][0])
    key = {"key": batch["keys"][0]}
    with source.operator.begin() as connection:
        outer = connection.begin_nested()
        connection.execute(SAVE, batch)
        allowed = connection.begin_nested()
        connection.execute(RECLAIM, batch)
        allowed.rollback()
        # Only the owner of these tables can make the synthetic pin.
        for table in _PINNED:
            connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
        connection.execute(text(pin), key)
        for table in _PINNED:
            connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")
        _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
        outer.rollback()


def test_the_latest_accounting_relay_is_never_deleted(source: Source) -> None:
    """The latest total of the agent and of a peer stays for the live guards."""
    peer = source.peer()
    source.call("grow", count=2, publisher=peer)
    for keys in (_family(source, "storage_usage"), _family(source, "publication_usage", peer)):
        batch = _accounting_batch(source, keys[-1])
        with source.runtime.begin() as connection:
            connection.execute(SAVE, batch)
            _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
            connection.execute(text("DELETE FROM control.recovery_relay_reclaim_batch"))


def test_a_late_publisher_accepts_that_its_relay_is_gone(source: Source) -> None:
    """A committed change never fails because a reclaim was faster than its publisher."""
    assert source.call("late_publisher") == {"deleted": True, "same": True}
    state = source.state()
    assert (state["pending"], state["gaps"], state["batch"]) == (0, 0, None)
