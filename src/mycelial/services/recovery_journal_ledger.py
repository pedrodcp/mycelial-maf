"""Hold the verified records of one stream, and find them again without a full scan.

A rule must see every record of the linked history, also the records of closed epochs that are
only in the archive. So this module gives no way to walk over all transactions: a rule asks for
the open ones, or for the ones that name an identity.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any, Protocol, overload
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from mycelial.services.recovery_journal import (
    AppendReceipt,
    OriginalRetentionFloorCapsule,
    SignedRecord,
)

_UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
# Not an identity of a record: it finds every signed retention floor.
RETENTION_FLOORS = b"retention-floors"


class StoredEntry(BaseModel):
    """One signed record and its receipt, as one line of a segment."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    signed: SignedRecord
    receipt: AppendReceipt | None = None


@dataclass
class Transaction:
    """One intent and, after its end, its terminal record."""

    intent: StoredEntry
    terminal: StoredEntry | None = None


class Archive(Protocol):
    """Answer the same questions for the archived epochs of one stream."""

    head: int

    def entry(self, sequence: int) -> StoredEntry: ...  # noqa: D102

    def record_hash(self, sequence: int) -> str: ...  # noqa: D102

    def find(self, record_hash: str) -> StoredEntry | None: ...  # noqa: D102

    def transaction(self, identifier: str) -> Transaction | None: ...  # noqa: D102

    def naming(self, key: bytes) -> list[Transaction]: ...  # noqa: D102

    def earliest_crossing(self, cut: int) -> int | None: ...  # noqa: D102


def identity_key(value: str) -> bytes:
    """Return the 16 bytes of an identity. Any other text is a programming error."""
    return UUID(value).bytes


def _walk(value: Any, found: set[bytes]) -> None:
    if isinstance(value, str):
        if len(value) == 36 and _UUID.fullmatch(value):
            found.add(bytes.fromhex(value.replace("-", "")))
    elif isinstance(value, dict):
        for item in value.values():
            _walk(item, found)
    elif isinstance(value, list):
        for item in value:
            _walk(item, found)


def identities(entry: StoredEntry) -> set[bytes]:
    """Name every identity in the data of a record, so that no rule needs its own index."""
    found: set[bytes] = set()
    data = entry.signed.record.data
    _walk(data.model_dump(mode="json"), found)
    if isinstance(data, OriginalRetentionFloorCapsule):
        found.add(RETENTION_FLOORS)
    return found


class Entries:
    """The gap-free records of a stream by sequence; the first ones can be in the archive."""

    def __init__(self, archive: Archive | None = None) -> None:
        """Continue after the last archived record."""
        self._archive = archive
        self.archived = archive.head if archive is not None else 0
        self._live: list[StoredEntry] = []
        self._hashes: dict[str, int] = {}

    def __len__(self) -> int:
        """Count all records, also the archived ones."""
        return self.archived + len(self._live)

    @property
    def live(self) -> int:
        """Count the records that are not in the archive."""
        return len(self._live)

    def present(self) -> list[StoredEntry]:
        """Return the records that are not in the archive."""
        return list(self._live)

    def append(self, entry: StoredEntry) -> None:
        """Add the next verified record."""
        self._hashes[entry.signed.recordHash] = len(self._live)
        self._live.append(entry)

    def _at(self, index: int) -> StoredEntry:
        if index >= self.archived:
            return self._live[index - self.archived]
        if self._archive is None or index < 0:
            raise IndexError(index)
        return self._archive.entry(index + 1)

    @overload
    def __getitem__(self, index: int) -> StoredEntry: ...

    @overload
    def __getitem__(self, index: slice) -> Iterator[StoredEntry]: ...

    def __getitem__(self, index: int | slice) -> StoredEntry | Iterator[StoredEntry]:
        """Read one record, or read a range one by one."""
        if isinstance(index, slice):
            return (self._at(item) for item in range(*index.indices(len(self))))
        return self._at(index + len(self) if index < 0 else index)

    def __iter__(self) -> Iterator[StoredEntry]:
        """Read all records in their order."""
        return self[:]

    def hash_at(self, sequence: int) -> str:
        """Return the hash of one record without a read of its content."""
        if self._archive is not None and 1 <= sequence <= self.archived:
            return self._archive.record_hash(sequence)
        return self._at(sequence - 1).signed.recordHash

    def by_hash(self, record_hash: str) -> StoredEntry | None:
        """Find the one record with this exact hash."""
        index = self._hashes.get(record_hash)
        if index is not None:
            return self._live[index]
        return self._archive.find(record_hash) if self._archive is not None else None


class Transactions:
    """Every transaction of a stream. The archive holds only finished ones."""

    def __init__(self, archive: Archive | None = None) -> None:
        """Start with the finished transactions of the archive."""
        self._archive = archive
        self._live: dict[str, Transaction] = {}
        self._open: dict[str, Transaction] = {}
        self._names: dict[bytes, dict[str, None]] = {}

    def get(self, identifier: str) -> Transaction | None:
        """Find a transaction by its ID, also when its epoch is closed."""
        found = self._live.get(identifier)
        if found is None and self._archive is not None:
            return self._archive.transaction(identifier)
        return found

    def __contains__(self, identifier: str) -> bool:
        """Tell if this ID is spent."""
        return self.get(identifier) is not None

    def __getitem__(self, identifier: str) -> Transaction:
        """Return a transaction that must exist."""
        found = self.get(identifier)
        if found is None:
            raise KeyError(identifier)
        return found

    def _index(self, identifier: str, entry: StoredEntry) -> None:
        for key in identities(entry):
            self._names.setdefault(key, {})[identifier] = None

    def begin(self, identifier: str, intent: StoredEntry) -> None:
        """Remember a new intent."""
        self._live[identifier] = self._open[identifier] = Transaction(intent)
        self._index(identifier, intent)

    def finish(self, identifier: str, terminal: StoredEntry) -> None:
        """Join the terminal record to its open intent."""
        self._open.pop(identifier).terminal = terminal
        self._index(identifier, terminal)

    def abort(self, identifier: str) -> None:
        """Forget an open intent whose source proved that it never committed."""
        intent = self._open.pop(identifier).intent
        del self._live[identifier]
        for key in identities(intent):
            del self._names[key][identifier]

    def open(self) -> list[tuple[str, Transaction]]:
        """Return each transaction that has no terminal record."""
        return list(self._open.items())

    @property
    def unresolved(self) -> int:
        """Count the transactions that have no terminal record."""
        return len(self._open)

    def _naming(self, key: bytes) -> list[Transaction]:
        found = [self._live[identifier] for identifier in self._names.get(key, ())]
        if self._archive is not None:
            found += self._archive.naming(key)
        found.sort(key=lambda value: value.intent.signed.record.sequence)
        return found

    def naming(self, *identities: str) -> list[Transaction]:
        """Return each transaction that names one of these identities, in the order of intents."""
        found = {
            value.intent.signed.record.sequence: value
            for identity in identities
            for value in self._naming(identity_key(identity))
        }
        return [found[sequence] for sequence in sorted(found)]

    def terminals_naming(self, identity: str) -> list[SignedRecord]:
        """Return the terminal records of the transactions that name this identity."""
        return [
            value.terminal.signed for value in self.naming(identity) if value.terminal is not None
        ]

    def closed_at(self, first: int, head: int) -> tuple[list[Transaction], list[int]]:
        """Split the live transactions at the end of a closed epoch.

        Return the ones that finished in the epoch, and the intents that were still open.
        """
        finished, waiting = [], []
        for value in self._live.values():
            intent = value.intent.signed.record.sequence
            end = value.terminal.signed.record.sequence if value.terminal is not None else None
            if end is not None and first <= end <= head:
                finished.append(value)
            elif intent <= head and (end is None or end > head):
                waiting.append(intent)
        return finished, sorted(waiting)

    def retention_floors(self) -> tuple[OriginalRetentionFloorCapsule, ...]:
        """Return every committed retention floor, the oldest first."""
        return tuple(
            value.terminal.signed.record.data
            for value in self._naming(RETENTION_FLOORS)
            if value.terminal is not None
            and isinstance(value.terminal.signed.record.data, OriginalRetentionFloorCapsule)
        )

    def complete_at(self, head: int) -> tuple[int, int]:
        """Return the last record before any open work at ``head``, and count that work."""
        transactions = [
            value for value in self._live.values() if value.intent.signed.record.sequence <= head
        ]
        unresolved = [
            value
            for value in transactions
            if value.terminal is None or value.terminal.signed.record.sequence > head
        ]
        cut = min((value.intent.signed.record.sequence for value in unresolved), default=head + 1)
        spans = sorted(
            (
                (
                    value.intent.signed.record.sequence,
                    value.terminal.signed.record.sequence if value.terminal else None,
                )
                for value in transactions
            ),
            reverse=True,
        )
        while True:
            before = cut
            for sequence, terminal in spans:
                if sequence < cut and (terminal is None or terminal >= cut):
                    cut = sequence
            if self._archive is not None and cut <= self._archive.head:
                cut = self._archive.earliest_crossing(cut) or cut
            if cut == before:
                return cut - 1, len(unresolved)
