"""Apply ordered signed changes to the exact rows of a fenced baseline."""

from __future__ import annotations

import copy
import time
from collections.abc import Callable, Iterator, Mapping
from typing import Any

from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

Row = dict[str, Any]
RowKey = tuple[str, tuple[str, ...]]
RowStep = Callable[[Row | None], Row | None]


def restore_conflict() -> ServiceFault:
    """Return the fault for signed facts that cannot both be true."""
    return ServiceFault("restore_projection_conflict", 409)


def intent_order(snapshot: RecoverySnapshot) -> dict[str, int]:
    """Give the sequence of each intent, by its transaction.

    An owner reserves its intent under the row lock. The terminal can come later and
    in another order, so only the intent gives the order of the source changes.
    """
    return {
        str(signed.record.transactionId): signed.record.sequence
        for signed in snapshot.journal.records
        if signed.record.phase == "intent"
    }


class RowReplay:
    """Collect the steps of each row, then run them before any target SQL lock."""

    def __init__(self, keys: Mapping[str, tuple[str, ...]]) -> None:
        """Name the identity columns of each family that this replay owns."""
        self._keys = keys
        self._steps: dict[RowKey, list[tuple[int, int, int, bool, RowStep]]] = {}
        self._rows: dict[RowKey, Row] = {}
        self._new: set[RowKey] = set()
        self._deadline = time.monotonic() + 300

    def guard(self) -> None:
        """Stop a replay that takes too long; the earlier projection stays."""
        if time.monotonic() >= self._deadline:
            raise ServiceFault("restore_projection_limit")

    def key(self, family: str, row: Row) -> RowKey:
        """Return the identity of one row."""
        return family, tuple(row[column] for column in self._keys[family])

    def add(
        self,
        family: str,
        identity: tuple[str, ...],
        step: RowStep,
        *,
        order: int,
        revision: int = 0,
        counted: bool = True,
    ) -> None:
        """Queue one step. A row revision, when the source has one, comes before the order."""
        history = self._steps.setdefault((family, identity), [])
        history.append((revision, order, len(history), counted, step))

    def run(self, snapshot: RecoverySnapshot) -> int:
        """Run each queued step once and count the ones that have no first fact."""
        deferred = 0
        if not self._steps:
            return deferred
        baseline: dict[RowKey, Row] = {}
        for family, row in snapshot.baseline.baseline.iter_records():
            self.guard()
            if family in self._keys and (found := self.key(family, row)) in self._steps:
                baseline[found] = copy.deepcopy(row)
        for found in sorted(self._steps):
            retained = baseline.get(found)
            for *_, counted, step in sorted(self._steps[found], key=lambda value: value[:3]):
                self.guard()
                result = step(retained)
                if result is None:
                    # The first fact of this subject is missing. Do not invent it.
                    deferred += counted
                else:
                    retained = result
            if retained is not None:
                self._rows[found] = retained
                if found not in baseline:
                    self._new.add(found)
        return deferred

    def project(self, family: str, row: Row) -> Row:
        """Return the replayed bookkeeping row; it permits no work."""
        return self._rows.get(self.key(family, row), row) if family in self._keys else row

    def additions(self) -> Iterator[tuple[str, Row]]:
        """Yield the rows that started after the fenced baseline."""
        for found in sorted(self._new):
            yield found[0], self._rows[found]
