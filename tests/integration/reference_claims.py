"""Keep online result claims fresh outside the reference harness's SQL transactions."""

from __future__ import annotations

import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import Connection

from mycelial.services.received_results import ReceivedResults, ResultPermission
from mycelial.services.settings import ServiceFault


class ReferenceClaims:
    """Refresh the two installed result guards while bounded decision jobs run.

    A validator's startup and execution can exceed one five-second observation.
    Refreshing uses separate transactions and online calls; the decision guard
    only consumes a fresh observation under its own local authority lock.
    """

    def __init__(self, receiver: ReceivedResults) -> None:
        self.receiver = receiver
        self._permissions: dict[UUID, ResultPermission | None] = {}
        self._lock = threading.Lock()
        self._changed = threading.Condition(self._lock)
        self._stop = threading.Event()
        self._pool = ThreadPoolExecutor(max_workers=1)
        self._futures: list[Future[None]] = []
        self._enabled = False
        self._durations: list[float] = []

    def add(self, artifact: UUID) -> None:
        """Require an initial live observation before admitting this result to any guard."""
        permission = self.receiver.permission(artifact)
        with self._lock:
            if artifact in self._permissions or len(self._permissions) >= 2:
                raise AssertionError("reference result guard already installed")
            self._permissions[artifact] = permission

    def start(self) -> None:
        """Enable result consumption only after both independent tasks have returned."""
        with self._lock:
            if len(self._permissions) != 2 or self._enabled:
                raise AssertionError("reference result guards are not ready to start")
            self._enabled = True
            artifacts = tuple(self._permissions)
            self._permissions = dict.fromkeys(artifacts)
        # One observer takes the results in turn. Two at once compete for the same
        # processors: a check then took 2.8 seconds in the middle, not 1.6.
        self._futures.append(self._pool.submit(self._refresh, artifacts))
        self.wait_ready()

    def wait_ready(self) -> None:
        """Await fresh observations outside SQL before spending a bounded check attempt."""
        deadline = time.monotonic() + 30
        with self._changed:
            while True:
                now = time.monotonic()
                if self._enabled and all(
                    permission is not None
                    and now - permission.checked_at < 3
                    and datetime.now(UTC) < permission.ends_at
                    for permission in self._permissions.values()
                ):
                    return
                remaining = deadline - now
                if remaining <= 0:
                    ages = [
                        None if permission is None else round(now - permission.checked_at, 2)
                        for permission in self._permissions.values()
                    ]
                    print(f"reference: result readiness timeout, ages_s={ages}", flush=True)
                    raise ServiceFault("received_result_unavailable", 403)
                self._changed.wait(min(0.1, remaining))

    def _refresh(self, artifacts: tuple[UUID, ...]) -> None:
        while not self._stop.is_set():
            started = time.monotonic()
            for artifact in artifacts:
                asked = time.monotonic()
                try:
                    permission: ResultPermission | None = self.receiver.permission(artifact)
                except ServiceFault as error:
                    print(f"reference: original refresh refused ({error.code})", flush=True)
                    permission = None
                self._durations.append(time.monotonic() - asked)
                with self._changed:
                    self._permissions[artifact] = permission
                    self._changed.notify_all()
                if self._stop.is_set():
                    return
            # Schedule from the start of the actual online observations, not their
            # completion. Slow claims must not silently add their duration to a fixed
            # sleep and carry the previous snapshot past five seconds.
            self._stop.wait(max(0.05, started + 1 - time.monotonic()))

    def assert_current(self, connection: Connection) -> None:
        """Refuse a failed/stale observation; never make remote calls under the SQL lock."""
        with self._lock:
            if not self._enabled:
                return  # no result is consumed while the independent tasks are still running
            snapshot = tuple(self._permissions.values())
        for permission in snapshot:
            if permission is None:
                raise ServiceFault("received_result_unavailable", 403)
            try:
                self.receiver.assert_current(connection, permission)
            except ServiceFault as error:
                age = time.monotonic() - permission.checked_at
                remaining = (permission.ends_at - datetime.now(UTC)).total_seconds()
                print(
                    f"reference: result guard refused ({error.code}, "
                    f"age={age:.2f}s, remaining={remaining:.2f}s)",
                    flush=True,
                )
                raise

    def close(self) -> None:
        """Stop refresh workers before their peer clients and database pools close."""
        self._stop.set()
        self._pool.shutdown(wait=True)
        if self._durations:
            taken = sorted(self._durations)
            print(
                f"reference: {len(taken)} observations, median={taken[len(taken) // 2]:.2f}s, "
                f"longest={taken[-1]:.2f}s",
                flush=True,
            )
        for future in self._futures:
            future.result()
