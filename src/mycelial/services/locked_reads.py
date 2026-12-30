"""Ask an identical question once while one transaction holds the agent's storage lock.

A guarded transaction proves the same authority facts in several nested guards. Each
writer of the facts read here first takes the same storage lock, so an identical
statement returns identical rows until this transaction writes or ends. Only rows are
kept, never a decision: each guard still runs all of its checks on them, and each clock
comparison still uses the current time.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Mapping
from typing import Any

from sqlalchemy import Connection, text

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


def _reads_only(statement: str) -> bool:
    return statement.lstrip()[:6].upper() == "SELECT" and all(
        name in _READ_FUNCTIONS for name in _FUNCTION.findall(statement)
    )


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
        known.clear()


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
    if known is not None and _LOCK in known and key in known:
        rows: list[dict[str, Any]] = copy.deepcopy(known[key])
        return rows
    rows = [dict(row) for row in connection.execute(text(statement), parameters).mappings()]
    if known is not None and _LOCK in known:
        known[key] = copy.deepcopy(rows)
    return rows
