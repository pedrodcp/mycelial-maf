"""Ask an identical question once while one transaction holds the agent's storage lock.

A guarded transaction proves the same authority facts in several nested guards. Each
writer of the facts read here first takes the same storage lock, so an identical
statement returns identical rows until this transaction writes or ends. Only rows are
kept, never a decision: each guard still runs all of its checks on them, and each clock
comparison still uses the current time.

``expect_reads`` also sends the questions of the last equal proof together, directly
after the lock. The answers are new rows of this transaction. Thus other work waits for
one reply while the lock is held, and not for one reply to each question.
"""

from __future__ import annotations

import re
import threading
from collections import OrderedDict
from collections.abc import Hashable, Mapping
from functools import lru_cache
from typing import Any

import psycopg
from psycopg.rows import dict_row
from sqlalchemy import Connection, text
from sqlalchemy.dialects.postgresql import psycopg as postgresql
from sqlalchemy.engine import Dialect
from sqlalchemy.exc import MultipleResultsFound

LOCKED_READS = "mycelial_locked_reads"
_LOCK = text("SELECT singleton FROM control.storage_usage FOR UPDATE")
_FUNCTION = re.compile(r"\b(?:control|payload)\.(\w+)\s*\(")
# These functions are STABLE or only raise. Any other one can write.
_READ_FUNCTIONS = frozenset(
    {
        "file_floor_capture_pending",
        "require_restored_class",
        "retention_bound",
        "retention_history_bound",
        "retention_record_exists",
    }
)


_Question = tuple[str, tuple[tuple[str, Any], ...]]
_DIALECT: Dialect = postgresql.dialect()  # type: ignore[no-untyped-call]
_MAX_PROOFS = 32
_MAX_QUESTIONS = 128
_MAX_UNUSED = 2
_PROOFS: OrderedDict[Hashable, dict[_Question, int]] = OrderedDict()
_PROOFS_LOCK = threading.Lock()


class _Recorder:
    """Collect the questions that one transaction really asks for a named proof."""

    def __init__(self, proof: Hashable) -> None:
        self.proof = proof
        self.used: dict[_Question, None] = {}


def _reads_only(statement: str) -> bool:
    return statement.lstrip()[:6].upper() == "SELECT" and all(
        name in _READ_FUNCTIONS for name in _FUNCTION.findall(statement)
    )


@lru_cache(maxsize=512)
def _driver_statement(statement: str) -> str:
    return str(text(statement).compile(dialect=_DIALECT))


def _plain_copy(value: Any) -> Any:
    """Copy the containers of a row. Its other values are immutable."""
    if type(value) is dict:
        return {key: _plain_copy(item) for key, item in value.items()}
    if type(value) is list:
        return [_plain_copy(item) for item in value]
    return value


def forget_on_write(
    connection: Connection,
    _cursor: Any,
    statement: str,
    _parameters: Any,
    _context: Any,
    _executemany: bool,
) -> None:
    """Forget the lock and all rows before a write, a savepoint or its rollback."""
    known = connection.info.get(LOCKED_READS)
    if known and not _reads_only(statement):
        finish_reads(known)
        known.clear()


def finish_reads(known: dict[Any, Any]) -> None:
    """Keep the texts and keys of the questions, never an answer, for the next equal proof."""
    recorder = known.pop(_Recorder, None)
    if recorder is None or not recorder.used:
        return
    with _PROOFS_LOCK:
        previous = _PROOFS.pop(recorder.proof, {})
        # A question of a later stage of the work is new, and an old one goes away.
        kept = dict.fromkeys(recorder.used, 0) | {
            question: unused + 1
            for question, unused in previous.items()
            if question not in recorder.used and unused < _MAX_UNUSED
        }
        _PROOFS[recorder.proof] = dict(list(kept.items())[:_MAX_QUESTIONS])
        while len(_PROOFS) > _MAX_PROOFS:
            _PROOFS.popitem(last=False)


def expect_reads(connection: Connection, proof: Hashable) -> None:
    """Ask the questions of the last equal proof in one exchange, while the lock is held.

    The name selects only which questions to ask early. A question that is missing here
    is asked when a guard needs it, and an answer that no guard needs is not used.
    """
    known = connection.info.get(LOCKED_READS)
    if known is None or _LOCK not in known or _Recorder in known:
        return
    known[_Recorder] = _Recorder(proof)
    with _PROOFS_LOCK:
        questions = [question for question in _PROOFS.get(proof, {}) if question not in known]
    driver = getattr(getattr(connection, "connection", None), "driver_connection", None)
    if len(questions) < 2 or not isinstance(driver, psycopg.Connection):
        return
    answers = []
    try:
        with driver.pipeline():
            driver.execute("SAVEPOINT expected_reads")
            for statement, parameters in questions:
                cursor = driver.cursor(row_factory=dict_row)
                cursor.execute(_driver_statement(statement), dict(parameters))
                answers.append(cursor)
            driver.execute("RELEASE SAVEPOINT expected_reads")
        rows = [cursor.fetchall() for cursor in answers]
    except psycopg.Error:
        # An old question can fail, for example for content that is gone. The guards
        # ask for what they need. The savepoint is after the lock, so the lock stays.
        try:
            driver.execute("ROLLBACK TO SAVEPOINT expected_reads")
        except psycopg.Error:
            return  # The next statement reports the lost connection or transaction.
        return
    known.update(zip(questions, rows, strict=True))


def proved_locked(connection: Connection, fact: Hashable) -> bool:
    """Tell if this transaction already proved a fact after it took the lock."""
    known = connection.info.get(LOCKED_READS)
    return known is not None and _LOCK in known and ("fact", fact) in known


def remember_proof(connection: Connection, fact: Hashable) -> None:
    """Keep a proved fact until this transaction writes or ends."""
    known = connection.info.get(LOCKED_READS)
    if known is not None and _LOCK in known:
        known["fact", fact] = True


def lock_storage(connection: Connection) -> None:
    """Take the storage lock. A transaction that still holds it need not ask again."""
    known = connection.info.get(LOCKED_READS)
    if known is not None and _LOCK in known:
        return
    connection.execute(_LOCK)
    if known is not None:
        known[_LOCK] = []


def read_locked(
    connection: Connection, statement: str, parameters: Mapping[str, Any]
) -> list[dict[str, Any]]:
    """Read rows whose every writer takes the storage lock first.

    Without the lock, or outside a runtime transaction, each call asks the database.
    The caller gets its own copy and can change it. The statement must not use a clock.
    """
    known = connection.info.get(LOCKED_READS)
    key = (statement, tuple(sorted(parameters.items())))
    if known is not None and _Recorder in known:
        known[_Recorder].used[key] = None
    if known is not None and _LOCK in known and key in known:
        rows: list[dict[str, Any]] = _plain_copy(known[key])
        return rows
    rows = [dict(row) for row in connection.execute(text(statement), parameters).mappings()]
    if known is not None and _LOCK in known:
        known[key] = _plain_copy(rows)
    return rows


def read_locked_row(
    connection: Connection, statement: str, parameters: Mapping[str, Any]
) -> dict[str, Any] | None:
    """Read at most one row in the same way."""
    rows = read_locked(connection, statement, parameters)
    if len(rows) > 1:
        raise MultipleResultsFound
    return rows[0] if rows else None


def read_locked_value(connection: Connection, statement: str, parameters: Mapping[str, Any]) -> Any:
    """Read the first column of at most one row in the same way. No row gives None."""
    row = read_locked_row(connection, statement, parameters)
    return None if row is None else next(iter(row.values()))
