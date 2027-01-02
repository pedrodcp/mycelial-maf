"""A remembered row must never outlive the lock or a write of its transaction."""

from __future__ import annotations

from contextlib import nullcontext
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import psycopg
import pytest
from sqlalchemy import Connection

from mycelial.services.locked_reads import (
    LOCKED_READS,
    expect_reads,
    finish_reads,
    forget_on_write,
    lock_storage,
    proved_locked,
    read_locked,
    remember_proof,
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


class Driver(psycopg.Connection[Any]):
    """Answer the questions of one exchange, or refuse one of them."""

    def __init__(self, refuse: str | None = None) -> None:
        self.refuse, self.sent = refuse, list[str]()

    def __del__(self, *_: Any) -> None:
        """No server connection exists."""

    def pipeline(self) -> Any:
        return nullcontext()

    def execute(self, statement: Any, *_: Any, **__: Any) -> Any:  # type: ignore[override]
        self.sent.append(str(statement))
        if self.refuse is not None and self.refuse in str(statement):
            raise psycopg.errors.RaiseException
        number = len(self.sent)
        return SimpleNamespace(fetchall=lambda: [{"record": {"early": number}}])

    def cursor(self, *_: Any, **__: Any) -> Any:
        cursor = SimpleNamespace()

        def execute(*arguments: Any) -> None:
            cursor.fetchall = self.execute(*arguments).fetchall

        cursor.execute = execute
        return cursor


def transaction(proof: object, driver: Driver, slots: list[str]) -> tuple[Database, list[Any]]:
    database, connection = pair()
    database.connection = SimpleNamespace(driver_connection=driver)  # type: ignore[attr-defined]
    lock_storage(connection)
    expect_reads(connection, cast(Any, proof))
    rows = [read_locked(connection, READ, {"slot": slot}) for slot in slots]
    finish_reads(database.info.pop(LOCKED_READS))
    return database, rows


def test_an_equal_proof_asks_its_last_questions_together_and_again() -> None:
    proof, driver = uuid4(), Driver()
    first, _ = transaction(proof, driver, ["policy", "limits"])
    assert first.asked == [LOCK, READ, READ]
    assert driver.sent == []
    for exchange in (1, 2):
        # The answers are new in each transaction. Only the questions are kept.
        database, rows = transaction(proof, driver, ["policy", "limits"])
        assert database.asked == [LOCK]
        assert len(driver.sent) == 4 * exchange
        assert rows[0] == [{"record": {"early": 4 * exchange - 2}}]
    other, _ = transaction(uuid4(), driver, ["policy", "limits"])
    assert other.asked == [LOCK, READ, READ]


def test_a_new_question_is_asked_when_it_is_needed_and_an_old_one_goes_away() -> None:
    proof, driver = uuid4(), Driver()
    transaction(proof, driver, ["policy", "limits"])
    database, _ = transaction(proof, driver, ["policy", "other", "last"])
    assert database.asked == [LOCK, READ, READ]
    for _ in range(3):
        transaction(proof, driver, ["policy", "other", "last"])
    driver.sent.clear()
    transaction(proof, driver, ["policy", "other", "last"])
    assert len([statement for statement in driver.sent if "SAVEPOINT" not in statement]) == 3


def test_a_refused_early_question_keeps_the_lock_and_gives_no_answer() -> None:
    proof = uuid4()
    transaction(proof, Driver(), ["policy", "limits"])
    driver = Driver(refuse="activation_slots")
    database, _ = transaction(proof, driver, ["policy", "limits"])
    assert driver.sent[-1] == "ROLLBACK TO SAVEPOINT expected_reads"
    assert database.asked == [LOCK, READ, READ]


def test_early_questions_need_the_lock_and_end_with_a_write() -> None:
    proof, driver = uuid4(), Driver()
    transaction(proof, driver, ["policy", "limits"])
    database, connection = pair()
    database.connection = SimpleNamespace(driver_connection=driver)  # type: ignore[attr-defined]
    expect_reads(connection, proof)
    assert driver.sent == []
    lock_storage(connection)
    expect_reads(connection, proof)
    connection.execute(cast(Any, "UPDATE control.goals SET record=record"))
    read_locked(connection, READ, {"slot": "policy"})
    assert database.asked[-1] == READ


def test_a_proved_fact_ends_with_the_lock_or_a_write() -> None:
    _, connection = pair()
    remember_proof(connection, "schema")
    assert not proved_locked(connection, "schema")
    lock_storage(connection)
    assert not proved_locked(connection, "schema")
    remember_proof(connection, "schema")
    assert proved_locked(connection, "schema")
    assert not proved_locked(connection, "other")
    connection.execute(cast(Any, "UPDATE control.goals SET record=record"))
    assert not proved_locked(connection, "schema")
