"""Prove reclaim of superseded child-task relays over real custody (ticket 62 WP3)."""

from __future__ import annotations

import json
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
TOMBSTONE = 2048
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


def test_the_latest_child_relay_of_an_open_row_stays(source: Source) -> None:
    """The live guards read the head until its row is closed."""
    subject = str(uuid4())
    keys = source.call("grow_child", family="work_tasks", subject=subject, count=2)["keys"]
    with source.operator.begin() as connection:
        batch = _batch(connection, keys[-1])
    with source.runtime.begin() as connection:
        connection.execute(SAVE, batch)
        _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
        connection.execute(text("DELETE FROM control.recovery_relay_reclaim_batch"))


@pytest.mark.parametrize("settled", [True, False], ids=["closed", "open"])
def test_a_marker_replaces_the_last_relays_of_a_closed_item(source: Source, settled: bool) -> None:
    """A closed task, child and decision each keep only 2 KiB, and their facts."""
    task, attempt = str(uuid4()), str(uuid4())
    source.call("grow_child", family="work_tasks", subject=task, count=16)
    source.call("grow_child", family="work_attempts", subject=attempt, count=20)
    decision = source.call("grow_child", family="work_tasks", count=1, decision=str(uuid4()))
    _own_rows(source, task, attempt, settled=settled)
    latest = _kept(source, task)[-1:], _kept(source, attempt)[-1:]
    before, held = source.state(), _child_relays(source)
    assert source.call("reclaim_child") == {"reclaimed": True}
    # The last relay of the task goes only after its older ones, and a scan waits
    # for 32 relays. So another open task brings its own older relays.
    other = str(uuid4())
    source.call("grow_child", family="work_tasks", subject=other, count=34)
    assert source.call("reclaim_child") == {"reclaimed": True}
    after = source.state()
    assert len(_kept(source, other)) == 1
    # A refused request is closed by its own decision, so it always gets a marker.
    assert _kept(source, decision["subject"]) == []
    assert (_kept(source, task), _kept(source, attempt)) == (([], []) if settled else latest)
    assert (after["pending"], after["gaps"], after["batch"]) == (0, 0, None)
    sealed = after["tombstones"] - before["tombstones"]
    assert sealed == (3 if settled else 1)
    # Earlier cases left relays that this reclaim deletes too, so count each one.
    removed = held - _child_relays(source)
    assert removed + 34 >= (37 if settled else 35) + 33
    added = after["relays"] - before["relays"]
    assert before["control"] - after["control"] == (removed - added) * RELAY - sealed * TOMBSTONE
    read = source.call("read_child", family="work_attempts", subject=attempt)
    assert read["prior"] == 21
    if not settled:
        assert (read["delegation"], read["marked"]) == (21, None)
        return
    assert read["marked"] is not None and read["marked"][1] is None
    assert source.call("read_child", family="work_tasks", subject=task)["state"] is None
    with source.operator.begin() as connection:
        facts = connection.execute(
            text("""
                SELECT facts FROM control.recovery_relay_tombstones
                WHERE relay_kind='child_change' AND row_key=CAST(:subject AS uuid)
            """),
            {"subject": attempt},
        ).scalar_one()
        assert (str(facts["providerRevision"]), facts["providerSha256"]) == ("21", f"{21:064x}")
    # A late change of a closed child is still captured, and it stays.
    source.call("grow_child", family="work_attempts", subject=attempt, count=1)
    assert len(_kept(source, attempt)) == 1
    settled_state = source.state()
    source.call("reclaim_child")
    assert source.state() == settled_state


def _child_relays(source: Source) -> int:
    with source.operator.begin() as connection:
        return int(
            connection.execute(
                text("SELECT count(*) FROM control.recovery_child_changes")
            ).scalar_one()
        )


def _own_rows(source: Source, task: str, attempt: str, *, settled: bool) -> None:
    """Add the rows that own the relays; only their state decides what is closed."""
    goal, operation = uuid4(), uuid4()
    lifecycle, child = ("cancelled", "finished") if settled else ("open", "running")
    stop = "confirmed" if settled else "requested"
    rows: list[tuple[str, dict[str, Any]]] = [
        (
            "work_tasks",
            {
                "task_id": task,
                "requester_id": str(uuid4()),
                "request_id": str(uuid4()),
                "input_received": False,
                "record": {
                    "lifecycle": lifecycle,
                    "cancellation": {"state": stop, "childrenStopState": stop},
                },
            },
        ),
        (
            "work_searches",
            {
                "goal_id": str(goal),
                "operation_id": str(operation),
                "scope_id": str(uuid4()),
                "artifact_id": str(uuid4()),
                "name": "fixture",
                "record": {"parentTaskRef": {"taskId": task}},
            },
        ),
        (
            "work_attempts",
            {
                "action_id": attempt,
                "goal_id": str(goal),
                "operation_id": str(operation),
                "provider_id": str(uuid4()),
                "request_id": str(uuid4()),
                "record": {"state": "accepted", "childState": child},
            },
        ),
    ]
    with source.operator.begin() as connection:
        for table, values in rows:
            connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
            connection.execute(
                text(f"""
                    INSERT INTO control.{table} SELECT (jsonb_populate_record(
                        NULL::control.{table},CAST(:row AS jsonb))).*
                """),  # noqa: S608 -- fixed table names only.
                {"row": json.dumps(values)},
            )
            connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")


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
