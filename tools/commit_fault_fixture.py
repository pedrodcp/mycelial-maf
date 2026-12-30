"""Break one chosen database commit of a real service, one time only.

A deferred trigger runs inside COMMIT, after all statements of the transaction. The sequence
it counts with ignores rollback, so a repeated transaction does not meet the same fault again.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Literal, cast
from uuid import uuid4

from sqlalchemy import Engine

from mycelial.services.database import create_pool
from mycelial.services.settings import DatabaseSettings, ServiceFault

type FaultMode = Literal["drop", "hold"]

# The database holds a commit this long, so that a test can kill the client during it.
HOLD_SECONDS = 2


@dataclass(frozen=True)
class CommitPoint:
    """Name the ``change``-th row change of one table, and what happens to its commit.

    ``drop`` closes the connection, so nothing is stored. ``hold`` delays the commit, which
    then succeeds although its client is dead.
    """

    table: str
    event: Literal["INSERT", "UPDATE"]
    mode: FaultMode
    change: int = 1

    def __str__(self) -> str:
        """Print one short line for the test record."""
        return f"{self.mode} {self.event} {self.table} #{self.change}"


class CommitFault:
    """Report if the chosen commit was reached."""

    def __init__(self, engine: Engine, sequence: str, change: int) -> None:
        """Watch the counter of one installed trigger."""
        self._engine, self._sequence, self._change = engine, sequence, change

    def reached(self) -> bool:
        """Read the counter, which is visible before the held commit ends."""
        with self._engine.begin() as connection:
            row = connection.exec_driver_sql(
                f"SELECT is_called,last_value FROM {self._sequence}"  # noqa: S608 - fixed name
            ).one()
        return bool(row[0]) and int(row[1]) >= self._change


@contextmanager
def commit_fault(administrator: DatabaseSettings, point: CommitPoint) -> Iterator[CommitFault]:
    """Install one fault in the database of ``administrator``, and remove it afterwards."""
    engine = create_pool(administrator, 1, control=False)
    name = f"public.fixture_fault_{uuid4().hex[:12]}"
    trigger = name.partition(".")[2]
    action = (
        "PERFORM pg_terminate_backend(pg_backend_pid()); PERFORM pg_sleep(1);"
        if point.mode == "drop"
        else f"PERFORM pg_sleep({HOLD_SECONDS});"
    )
    try:
        with engine.begin() as connection:
            connection.exec_driver_sql(f"CREATE SEQUENCE {name}")
            connection.exec_driver_sql(
                f"CREATE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER "
                f"SET search_path=pg_catalog AS $$ BEGIN "
                f"IF nextval('{name}')={point.change} THEN {action} END IF; "
                f"RETURN NULL; END $$"
            )
            connection.exec_driver_sql(
                f"CREATE CONSTRAINT TRIGGER {trigger} AFTER {point.event} ON control.{point.table} "
                f"DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {name}()"
            )
        try:
            yield CommitFault(engine, name, point.change)
        finally:
            _remove(engine, point.table, trigger, name)
    finally:
        engine.dispose()


def _remove(engine: Engine, table: str, trigger: str, name: str) -> None:
    """Repeat the removal while the service holds the table."""
    from sqlalchemy.exc import SQLAlchemyError

    deadline = time.monotonic() + 20
    while True:
        try:
            with engine.begin() as connection:
                connection.exec_driver_sql(f"DROP TRIGGER IF EXISTS {trigger} ON control.{table}")
                connection.exec_driver_sql(f"DROP FUNCTION IF EXISTS {name}()")
                connection.exec_driver_sql(f"DROP SEQUENCE IF EXISTS {name}")
            return
        except SQLAlchemyError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.2)


@contextmanager
def crash_when_reached(fault: CommitFault, crash: Callable[[], None]) -> Iterator[None]:
    """Run ``crash`` one time, as soon as the held commit starts."""
    stopped = threading.Event()
    failures: list[BaseException] = []

    def watch() -> None:
        try:
            while not stopped.is_set():
                if fault.reached():
                    crash()
                    return
                time.sleep(0.02)
        except BaseException as error:  # noqa: BLE001 - reported by the test thread below
            failures.append(error)

    thread = threading.Thread(target=watch, daemon=True)
    thread.start()
    try:
        yield
    finally:
        stopped.set()
        thread.join(timeout=90)
    if failures:
        raise failures[0]


class _Persistent:
    """Repeat each unchanged call of one client while its service is away.

    Only "try again later" (503) is repeated, with the same identities, as a careful caller
    does. Every other answer goes to the test.
    """

    def __init__(self, client: Any, *, seconds: float = 60) -> None:
        """Wrap one installed SDK client."""
        self._client, self._seconds = client, seconds

    def __getattr__(self, name: str) -> Any:
        """Return the repeating form of one client method."""
        method = getattr(self._client, name)

        def call(*arguments: Any, **options: Any) -> Any:
            until = time.monotonic() + self._seconds
            while True:
                try:
                    return method(*arguments, **options)
                except ServiceFault as error:
                    if error.status != 503 or time.monotonic() >= until:
                        raise
                time.sleep(0.2)

        return call


def persistent[T](client: T, *, seconds: float = 60) -> T:
    """Wrap one installed SDK client, store or broker so that it repeats after a 503."""
    return cast(T, _Persistent(client, seconds=seconds))
