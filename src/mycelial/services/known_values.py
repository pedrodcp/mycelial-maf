"""Remember which exact local values already passed a check that depends only on the value.

An agent reads the same immutable records from its own database many times for each
permission decision. The form of a record cannot change while its bytes stay equal, so
a repeat of a successful form check of equal bytes gives the same answer. Only digests
are kept, and a failure is never kept. Current authority, expiry, revocation and
digests of stored rows are not form checks: each caller still proves them every time.

Use this only for values that come from the agent's own database. For a value from a
peer, a faster answer could tell the peer that another agent sent the same value.
"""

from __future__ import annotations

import hashlib
import marshal
import threading
from collections import OrderedDict
from collections.abc import Mapping
from typing import Any

from mycelial.services.contracts import validate_record


class KnownValues:
    """Keep a bounded set of digests of values that passed."""

    def __init__(self, limit: int = 2048) -> None:
        """Start empty. The least recently used digest leaves first."""
        self._limit = limit
        self._lock = threading.Lock()
        self._digests: OrderedDict[bytes, None] = OrderedDict()

    @staticmethod
    def digest(value: Any) -> bytes | None:
        """Identify exact plain values. Each type has its own code, so 1, 1.0 and True differ.

        Version 0 writes no references, so equal values give equal bytes. Another order
        of keys only gives a repeat of the check. A value that is not plain has no digest.
        """
        try:
            return hashlib.sha256(marshal.dumps(value, 0)).digest()
        except ValueError:
            return None

    def known(self, digest: bytes | None) -> bool:
        """Tell if the exact value already passed."""
        if digest is None:
            return False
        with self._lock:
            if digest not in self._digests:
                return False
            self._digests.move_to_end(digest)
            return True

    def remember(self, digest: bytes | None) -> None:
        """Record a success."""
        if digest is None:
            return
        with self._lock:
            self._digests[digest] = None
            self._digests.move_to_end(digest)
            while len(self._digests) > self._limit:
                self._digests.popitem(last=False)


_RECORDS = KnownValues()


def validate_stored(name: str, value: Mapping[str, Any]) -> None:
    """Validate a record of this agent's own database against the contract bundle."""
    digest = KnownValues.digest((name, value))
    if _RECORDS.known(digest):
        return
    validate_record(name, value)
    _RECORDS.remember(digest)
