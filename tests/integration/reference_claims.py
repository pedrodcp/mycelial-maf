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
        self._stop = threading.Event()
        self._pool = ThreadPoolExecutor(max_workers=2)
        self._futures: list[Future[None]] = []

    def add(self, artifact: UUID) -> None:
        """Require an initial live observation before admitting this result to any guard."""
        permission = self.receiver.permission(artifact)
        with self._lock:
            if artifact in self._permissions or len(self._permissions) >= 2:
                raise AssertionError("reference result guard already installed")
            self._permissions[artifact] = permission
        self._futures.append(self._pool.submit(self._refresh, artifact))

    def _refresh(self, artifact: UUID) -> None:
        while not self._stop.wait(2):
            try:
                permission: ResultPermission | None = self.receiver.permission(artifact)
            except ServiceFault as error:
                print(f"reference: original refresh refused ({error.code})", flush=True)
                permission = None
            with self._lock:
                self._permissions[artifact] = permission

    def assert_current(self, connection: Connection) -> None:
        """Refuse a failed/stale observation; never make remote calls under the SQL lock."""
        with self._lock:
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
        for future in self._futures:
            future.result()
