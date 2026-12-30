"""Hold one database lock until two real clients wait for it, so that they race.

The lock is an ordinary row lock of the operator. It changes no row and no code of the service.
"""

from __future__ import annotations

import time
from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import Connection

from mycelial.services.database import create_pool
from mycelial.services.settings import DatabaseSettings


class HeldLock:
    """Count the sessions that a held lock stops."""

    def __init__(self, connection: Connection) -> None:
        """Watch the database of one open transaction."""
        self._connection = connection

    def wait_for(self, sessions: int, seconds: float = 20) -> None:
        """Return when at least this number of sessions waits, directly or behind another one."""
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            # One transaction sees one copy of the activity, until it drops that copy.
            self._connection.exec_driver_sql("SELECT pg_stat_clear_snapshot()")
            waiting = self._connection.exec_driver_sql(
                "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
                "AND cardinality(pg_blocking_pids(pid))>0"
            ).scalar_one()
            if int(waiting) >= sessions:
                return
            time.sleep(0.01)
        raise AssertionError("race_fixture_sessions_not_observed")


@contextmanager
def hold_receipts(administrator: DatabaseSettings) -> Iterator[HeldLock]:
    """Hold the row that each new receipt locks first. Its waiters give up after one second."""
    engine = create_pool(administrator, 1, control=False)
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(
                "SELECT singleton FROM control.storage_usage WHERE singleton FOR UPDATE"
            )
            yield HeldLock(connection)
    finally:
        engine.dispose()
