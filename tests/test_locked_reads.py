"""A remembered row must never outlive the lock or a write of its transaction."""

from __future__ import annotations

from typing import Any, cast
from uuid import uuid4

import pytest
from sqlalchemy import Connection

from mycelial.services.locked_reads import (
    LOCKED_READS,
    forget_on_write,
    lock_storage,
    read_locked,
)

READ = "SELECT record FROM control.activation_slots WHERE slot=:slot"
LOCK = "SELECT singleton FROM control.storage_usage FOR UPDATE"


class Database:
    """Answer each statement with a new number, as a changing database could."""

    def __init__(self, *, runtime: bool = True) -> None:
        self.info: dict[str, Any] = {LOCKED_READS: {}} if runtime else {}
        self.asked: list[str] = []

    def execute(self, statement: Any, _parameters: Any = None) -> Database:
        forget_on_write(cast(Connection, self), None, str(statement), None, None, False)
        self.asked.append(str(statement))
        return self

    def mappings(self) -> list[dict[str, Any]]:
        return [{"record": {"number": [len(self.asked)]}}]


def pair(**options: bool) -> tuple[Database, Connection]:
    database = Database(**options)
    return database, cast(Connection, database)


def test_the_lock_and_an_identical_read_are_asked_once() -> None:
    database, connection = pair()
    for _ in range(3):
        lock_storage(connection)
        assert read_locked(connection, READ, {"slot": "policy"})[0]["record"] == {"number": [2]}
    read_locked(connection, READ, {"slot": "limits"})
    assert database.asked == [LOCK, READ, READ]


def test_a_caller_cannot_change_the_remembered_rows() -> None:
    _, connection = pair()
    lock_storage(connection)
    for _ in range(3):
        rows = read_locked(connection, READ, {"slot": "policy"})
        assert rows == [{"record": {"number": [2]}}]
        rows[0]["record"]["number"].append(9)
        rows.clear()


def test_without_the_lock_each_read_asks_the_database() -> None:
    database, connection = pair()
    first = read_locked(connection, READ, {"slot": "policy"})
    assert read_locked(connection, READ, {"slot": "policy"}) != first
    # A row that was read before the lock can be old. It is not used after the lock.
    lock_storage(connection)
    read_locked(connection, READ, {"slot": "policy"})
    assert database.asked == [READ, READ, LOCK, READ]


def test_outside_a_runtime_transaction_nothing_is_remembered() -> None:
    database, connection = pair(runtime=False)
    for _ in range(2):
        lock_storage(connection)
        read_locked(connection, READ, {"slot": "policy"})
    assert database.asked == [LOCK, READ, LOCK, READ]


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE control.activation_slots SET revision=2",
        "\n  insert into control.goals VALUES (1)",
        "DELETE FROM payload.origin_contents",
        "WITH gone AS (DELETE FROM control.goals RETURNING 1) SELECT * FROM gone",
        "SAVEPOINT sa_savepoint_1",
        "ROLLBACK TO SAVEPOINT sa_savepoint_1",
        "RELEASE SAVEPOINT sa_savepoint_1",
        "SELECT control.apply_retention_quota_refund(:id)",
        "SELECT x FROM control.goals, control.some_new_function (1)",
    ],
)
def test_each_possible_write_forgets_the_lock_and_the_rows(statement: str) -> None:
    database, connection = pair()
    lock_storage(connection)
    read_locked(connection, READ, {"slot": "policy"})
    connection.execute(cast(Any, statement))
    # The lock can be gone after a savepoint rollback, so it must be asked again too.
    read_locked(connection, READ, {"slot": "policy"})
    lock_storage(connection)
    read_locked(connection, READ, {"slot": "policy"})
    assert database.asked == [LOCK, READ, statement, READ, LOCK, READ]


@pytest.mark.parametrize(
    "statement",
    [
        "SELECT control.retention_bound(:id)",
        "  select * FROM control.goals WHERE goal_id=:goal FOR UPDATE",
        "SELECT extract(epoch FROM clock_timestamp())",
    ],
)
def test_a_plain_read_keeps_the_rows(statement: str) -> None:
    database, connection = pair()
    lock_storage(connection)
    read_locked(connection, READ, {"id": uuid4()} | {"slot": "policy"})
    connection.execute(cast(Any, statement))
    lock_storage(connection)
    assert database.asked == [LOCK, READ, statement]
