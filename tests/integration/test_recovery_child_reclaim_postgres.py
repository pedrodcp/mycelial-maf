"""Prove reclaim of superseded child-task relays over real custody (ticket 62 WP3)."""

from __future__ import annotations

import os
import platform
from typing import Any
from uuid import UUID, uuid4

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


def _kept(source: Source, subject: str) -> list[str]:
    with source.operator.begin() as connection:
        return list(
            connection.execute(
                text("""
                    SELECT change_id::text FROM control.recovery_child_changes
                    WHERE subject=CAST(:subject AS uuid) ORDER BY ordinal
                """),
                {"subject": subject},
            ).scalars()
        )


def test_reclaim_keeps_the_latest_child_state(source: Source) -> None:
    """Old relays of a row go, their bytes come back, and each guard still answers."""
    task, attempt = str(uuid4()), str(uuid4())
    tasks = source.call("grow_child", family="work_tasks", subject=task, count=20)["keys"]
    attempts = source.call("grow_child", family="work_attempts", subject=attempt, count=20)["keys"]
    before = source.state()
    assert source.call("reclaim_child") == {"reclaimed": True}
    after = source.state()
    assert _kept(source, task) == tasks[-1:]
    assert _kept(source, attempt) == attempts[-1:]
    assert (after["pending"], after["gaps"], after["batch"]) == (0, 0, None)
    assert after["tombstones"] == before["tombstones"]
    # 38 child relays go and one accounting relay records the release.
    added = after["relays"] - before["relays"]
    assert before["control"] - after["control"] == (38 - added) * RELAY
    read = source.call("read_child", family="work_tasks", subject=task)
    assert read["state"]["revision"] == 21
    read = source.call("read_child", family="work_attempts", subject=attempt)
    assert (read["state"]["providerRevision"], read["delegation"]) == (21, 21)
    # The row goes on from the relay that stayed, and a few leftovers wait.
    source.call("grow_child", family="work_attempts", subject=attempt, count=2)
    settled = source.state()
    source.call("reclaim_child")
    assert source.state() == settled


@pytest.mark.parametrize(
    ("spoil", "allowed"),
    [
        ("SELECT CAST(:key AS uuid),CAST(:subject AS uuid)", True),
        (
            """
            INSERT INTO control.recovery_child_gaps
            SELECT (jsonb_populate_record(NULL::control.recovery_child_gaps,
                jsonb_build_object('family',family,'subject',subject,
                    'first_change_id',gen_random_uuid()))).*
            FROM control.recovery_child_changes WHERE change_id=CAST(:key AS uuid)
            """,
            False,
        ),
        (
            """
            UPDATE control.recovery_child_changes SET terminal_receipt=NULL
            WHERE subject=CAST(:subject AS uuid) AND ordinal>(SELECT ordinal
                FROM control.recovery_child_changes WHERE change_id=CAST(:key AS uuid))
            """,
            False,
        ),
        (
            """
            UPDATE control.recovery_child_changes SET terminal_receipt=NULL
            WHERE subject=CAST(:subject AS uuid) AND ordinal<(SELECT ordinal
                FROM control.recovery_child_changes WHERE change_id=CAST(:key AS uuid))
            """,
            False,
        ),
        (
            """
            UPDATE control.recovery_child_changes
            SET capsule=jsonb_set(capsule,'{after,kind}','"attempt"')
            WHERE subject=CAST(:subject AS uuid) AND ordinal>(SELECT ordinal
                FROM control.recovery_child_changes WHERE change_id=CAST(:key AS uuid))
            """,
            False,
        ),
    ],
    ids=["none", "gap", "later-unpublished", "earlier-unpublished", "latest-delegation"],
)
def test_the_database_keeps_a_needed_child_relay(source: Source, spoil: str, allowed: bool) -> None:
    """The delete step checks each rule itself; without a spoiled row it accepts."""
    subject = str(uuid4())
    keys = source.call("grow_child", family="work_attempts", subject=subject, count=3)["keys"]
    with source.operator.begin() as connection:
        outer = connection.begin_nested()
        for table in ("recovery_child_changes", "recovery_child_gaps"):
            connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
        connection.execute(text(spoil), {"key": keys[1], "subject": subject})
        for table in ("recovery_child_changes", "recovery_child_gaps"):
            connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")
        batch = _batch(connection, keys[1])
        connection.execute(SAVE, batch)
        if allowed:
            released = connection.execute(RECLAIM, batch).all()
            assert [row[1] for row in released] == [RELAY]
        else:
            _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
        outer.rollback()


def test_the_latest_child_relay_is_never_deleted(source: Source) -> None:
    """The live guards read the head, also after its row has ended."""
    subject = str(uuid4())
    keys = source.call("grow_child", family="work_tasks", subject=subject, count=2)["keys"]
    with source.operator.begin() as connection:
        batch = _batch(connection, keys[-1])
    with source.runtime.begin() as connection:
        connection.execute(SAVE, batch)
        _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
        connection.execute(text("DELETE FROM control.recovery_relay_reclaim_batch"))


def _batch(connection: Any, key: str) -> dict[str, Any]:
    digest = connection.execute(
        text("""
            SELECT terminal_receipt->>'recordHash'
            FROM control.recovery_child_changes WHERE change_id=CAST(:key AS uuid)
        """),
        {"key": key},
    ).scalar_one()
    return {
        "kind": "child_change",
        "keys": [UUID(key)],
        "hashes": [digest],
        "operation": uuid4(),
    }
