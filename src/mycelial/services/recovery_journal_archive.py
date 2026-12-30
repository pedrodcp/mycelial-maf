"""Keep closed epochs of a journal in a read-only archive with an index on disk.

An archived epoch has the exact bytes of its sealed segments and one index file. A signed
manifest pins both. The manifest stays in the anchor directory, so a lost or changed archive
is found at the next start. Nothing here deletes an archived epoch.
"""

from __future__ import annotations

import hashlib
import os
import re
import sqlite3
import stat
from collections.abc import Iterable, Iterator, Sequence
from contextlib import closing
from pathlib import Path
from typing import Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from mycelial.services.recovery_journal import (
    MAX_FRAME,
    MAX_SAFE,
    RECORD_DOMAIN,
    Digest,
    KeyId,
    Scope,
    canonical,
    digest,
)
from mycelial.services.recovery_journal_ledger import StoredEntry, Transaction, identities
from mycelial.services.settings import ServiceFault

ARCHIVE_DOMAIN = b"mycelial-recovery-epoch-archive-v1\x00"
MANIFEST_BYTES = 4096
_PARTIAL = re.compile(r"\.[0-9a-f]{32}\.part")
_SCHEMA = """
CREATE TABLE segments(name TEXT PRIMARY KEY, bytes INTEGER NOT NULL, sha256 TEXT NOT NULL);
CREATE TABLE entries(sequence INTEGER PRIMARY KEY, segment TEXT NOT NULL, start INTEGER NOT NULL,
    length INTEGER NOT NULL, hash BLOB NOT NULL);
CREATE TABLE transactions(intent INTEGER PRIMARY KEY, id BLOB NOT NULL,
    terminal INTEGER NOT NULL);
CREATE TABLE names(key BLOB NOT NULL, intent INTEGER NOT NULL, PRIMARY KEY(key, intent))
    WITHOUT ROWID;
CREATE TABLE open(intent INTEGER PRIMARY KEY);
"""
_INDEXES = """
CREATE UNIQUE INDEX entry_hash ON entries(hash);
CREATE UNIQUE INDEX transaction_id ON transactions(id);
"""


class ArchiveManifest(BaseModel):
    """Pin every byte of one archived epoch."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    version: Literal[1] = 1
    kind: Literal["epoch_archived"] = "epoch_archived"
    streamId: str
    epoch: int = Field(ge=1, le=MAX_SAFE)
    firstSequence: int = Field(ge=1, le=MAX_SAFE)
    headSequence: int = Field(ge=1, le=MAX_SAFE)
    headHash: Digest
    # The anchor of a closed epoch never changes, so its exact bytes are pinned too.
    anchorSha256: Digest
    indexSha256: Digest
    # Every scope of the linked history up to this epoch.
    scopes: list[Scope]
    keyId: KeyId
    signature: str = Field(max_length=88)


def manifest_name(prefix: str) -> str:
    """Name the manifest of an epoch in the anchor directory."""
    return prefix + ".archive.json"


def _index_name(prefix: str) -> str:
    return prefix + ".index.sqlite"


def _key(identifier: str) -> bytes:
    return UUID(identifier).bytes


class ArchiveDirectory:
    """The private directory of all archived epochs of one custodian."""

    def __init__(self, path: Path, descriptor: int, limit: int) -> None:
        """Take over an open private directory."""
        self.path, self.descriptor, self.limit = path, descriptor, limit

    def names(self) -> list[str]:
        """List the files, and refuse everything that is not a private regular file."""
        found = []
        with os.scandir(self.descriptor) as entries:
            for entry in entries:
                info = entry.stat(follow_symlinks=False)
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
                    raise ServiceFault("journal_unavailable")
                found.append(entry.name)
        return sorted(found)

    def of_epoch(self, prefix: str) -> list[str]:
        """List the files of one epoch."""
        return [name for name in self.names() if name.startswith(prefix + ".")]

    def usage(self) -> int:
        """Return the size of all files."""
        return sum(
            os.stat(name, dir_fd=self.descriptor, follow_symlinks=False).st_size
            for name in self.names()
        )

    def discard(self, prefix: str) -> None:
        """Remove the unfinished copy of an epoch that has no manifest.

        The caller has loaded and verified the live segments of this epoch.
        """
        for name in self.names():
            if name.startswith(prefix + ".") or _PARTIAL.fullmatch(name):
                os.unlink(name, dir_fd=self.descriptor)
        os.fsync(self.descriptor)

    def open(self, name: str) -> int:
        """Open one finished file."""
        descriptor = os.open(
            name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=self.descriptor
        )
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o400
            or info.st_nlink != 1
        ):
            os.close(descriptor)
            raise ServiceFault("journal_unavailable")
        return descriptor

    def digest(self, name: str) -> tuple[int, str]:
        """Read a finished file again, and return its size and hash."""
        with os.fdopen(self.open(name), "rb") as stream:
            value = hashlib.file_digest(stream, "sha256").hexdigest()
            return stream.tell(), value

    def create(self) -> tuple[str, int]:
        """Start one partial file."""
        name = f".{uuid4().hex}.part"
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
        return name, os.open(name, flags, 0o600, dir_fd=self.descriptor)

    def finish(self, partial: str, name: str) -> None:
        """Make a complete partial file durable and read-only, then give it its name."""
        descriptor = os.open(partial, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=self.descriptor)
        try:
            os.fchmod(descriptor, 0o400)
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        os.rename(partial, name, src_dir_fd=self.descriptor, dst_dir_fd=self.descriptor)
        os.fsync(self.descriptor)


class ArchivedEpoch:
    """Read one archived epoch through its verified index."""

    def __init__(self, directory: ArchiveDirectory, prefix: str, manifest: ArchiveManifest) -> None:
        """Refuse an archive with a missing, extra or changed file."""
        self.directory, self.manifest = directory, manifest
        index = _index_name(prefix)
        try:
            present = set(directory.of_epoch(prefix))
            if index not in present or directory.digest(index)[1] != manifest.indexSha256:
                raise ServiceFault("journal_unavailable")
            self.index = sqlite3.connect(
                f"{(directory.path / index).as_uri()}?mode=ro&immutable=1",
                uri=True,
                isolation_level=None,
                check_same_thread=False,
            )
            segments = self.index.execute("SELECT name,bytes,sha256 FROM segments").fetchall()
            self.bytes = sum(size for _, size, _ in segments)
            if present != {index, *(name for name, _, _ in segments)} or any(
                directory.digest(name) != (size, sha256) for name, size, sha256 in segments
            ):
                raise ServiceFault("journal_unavailable")
            if self.record_hash(manifest.headSequence) != manifest.headHash:
                raise ServiceFault("journal_unavailable")
        except OSError, sqlite3.Error:
            raise ServiceFault("journal_unavailable") from None

    def rows(self, statement: str, *values: object) -> list[tuple[int, ...]]:
        """Run one fixed query of this module."""
        try:
            return self.index.execute(statement, values).fetchall()
        except sqlite3.Error:
            raise ServiceFault("journal_unavailable") from None

    def record_hash(self, sequence: int) -> str:
        """Return the pinned hash of one record."""
        rows = self.index.execute(
            "SELECT hash FROM entries WHERE sequence=?", (sequence,)
        ).fetchall()
        if len(rows) != 1:
            raise ServiceFault("journal_unavailable")
        return bytes(rows[0][0]).hex()

    def entry(self, sequence: int) -> StoredEntry:
        """Read one record, and compare its content with the pinned hash again."""
        try:
            [(name, start, length, expected)] = self.index.execute(
                "SELECT segment,start,length,hash FROM entries WHERE sequence=?", (sequence,)
            ).fetchall()
            descriptor = self.directory.open(name)
            try:
                line = os.pread(descriptor, length, start)
            finally:
                os.close(descriptor)
            stored = StoredEntry.model_validate_json(line)
        except OSError, ValueError, ValidationError, sqlite3.Error:
            raise ServiceFault("journal_unavailable") from None
        if (
            canonical(stored) + b"\n" != line
            or stored.signed.recordHash != bytes(expected).hex()
            or stored.signed.recordHash != digest(RECORD_DOMAIN, stored.signed.record)
            or stored.signed.record.sequence != sequence
        ):
            raise ServiceFault("journal_unavailable")
        return stored

    def close(self) -> None:
        """Release the index file."""
        self.index.close()


class StreamArchive:
    """Answer the questions of a ledger for all archived epochs of its stream."""

    def __init__(self, epochs: Sequence[ArchivedEpoch]) -> None:
        """Take the archived epochs in their order, without a gap between them."""
        self.epochs = list(epochs)
        following = 1
        for epoch in self.epochs:
            if epoch.manifest.firstSequence != following:
                raise ServiceFault("journal_unavailable")
            following = epoch.manifest.headSequence + 1
        self.head = following - 1

    def _of(self, sequence: int) -> ArchivedEpoch:
        for epoch in self.epochs:
            if epoch.manifest.firstSequence <= sequence <= epoch.manifest.headSequence:
                return epoch
        raise ServiceFault("journal_unavailable")

    def entry(self, sequence: int) -> StoredEntry:
        """Read one archived record."""
        return self._of(sequence).entry(sequence)

    def record_hash(self, sequence: int) -> str:
        """Return the hash of one archived record."""
        return self._of(sequence).record_hash(sequence)

    def find(self, record_hash: str) -> StoredEntry | None:
        """Find an archived record by its hash."""
        for epoch in self.epochs:
            query = "SELECT sequence FROM entries WHERE hash=?"
            for (sequence,) in epoch.rows(query, bytes.fromhex(record_hash)):
                return epoch.entry(sequence)
        return None

    def _join(self, rows: Iterable[tuple[int, ...]]) -> list[Transaction]:
        # An intent can be in an older epoch than its terminal record.
        return [Transaction(self.entry(intent), self.entry(terminal)) for intent, terminal in rows]

    def transaction(self, identifier: str) -> Transaction | None:
        """Find a finished transaction by its ID."""
        for epoch in self.epochs:
            query = "SELECT intent,terminal FROM transactions WHERE id=?"
            for found in self._join(epoch.rows(query, _key(identifier))):
                return found
        return None

    def naming(self, key: bytes) -> list[Transaction]:
        """Read each finished transaction that names an identity."""
        query = "SELECT intent,terminal FROM names JOIN transactions USING(intent) WHERE key=?"
        return [found for epoch in self.epochs for found in self._join(epoch.rows(query, key))]

    def earliest_crossing(self, cut: int) -> int | None:
        """Return the first intent before ``cut`` whose terminal record is not before it."""
        query = "SELECT min(intent) FROM transactions WHERE intent<? AND terminal>=?"
        found = [
            row[0]
            for epoch in self.epochs
            if epoch.manifest.headSequence >= cut
            for row in epoch.rows(query, cut, cut)
            if row[0] is not None
        ]
        return min(found, default=None)

    def open_intents(self) -> Iterator[StoredEntry]:
        """Read each intent that had no terminal record when the last epoch closed."""
        for (sequence,) in self.epochs[-1].rows("SELECT intent FROM open ORDER BY intent"):
            yield self.entry(sequence)

    def close(self) -> None:
        """Release all index files."""
        for epoch in self.epochs:
            epoch.close()


def write_epoch(
    directory: ArchiveDirectory,
    storage: int,
    prefix: str,
    segments: Sequence[str],
    entries: Iterable[StoredEntry],
    finished: Iterable[Transaction],
    open_intents: Iterable[int],
) -> str:
    """Copy one closed epoch, read it again, and return the hash of its index.

    ``entries`` are the verified records of exactly these ``segments``. Raise
    ``journal_capacity_exceeded`` when the archive has no space for them.
    """
    directory.discard(prefix)
    size = sum(os.stat(name, dir_fd=storage, follow_symlinks=False).st_size for name in segments)
    if directory.usage() + size > directory.limit:
        raise ServiceFault("journal_capacity_exceeded")
    partial, descriptor = directory.create()
    os.close(descriptor)
    with closing(sqlite3.connect(directory.path / partial, isolation_level=None)) as index:
        # A stop leaves an unnamed partial file, so the index needs no journal of its own.
        index.executescript(
            "PRAGMA journal_mode=OFF;PRAGMA synchronous=OFF;PRAGMA temp_store=MEMORY;" + _SCHEMA
        )
        index.execute("BEGIN")
        expected = iter(entries)
        for name in segments:
            copied = _copy(directory, storage, name, expected, index)
            if directory.digest(name) != copied:
                raise ServiceFault("journal_unavailable")
            index.execute("INSERT INTO segments VALUES(?,?,?)", (name, *copied))
        if next(expected, None) is not None:
            raise ServiceFault("journal_unavailable")
        for value in finished:
            intent, terminal = value.intent.signed.record, value.terminal
            if terminal is None or intent.transactionId is None:
                raise ServiceFault("journal_unavailable")
            index.execute(
                "INSERT INTO transactions VALUES(?,?,?)",
                (intent.sequence, _key(intent.transactionId), terminal.signed.record.sequence),
            )
            index.executemany(
                "INSERT INTO names VALUES(?,?)",
                (
                    (key, intent.sequence)
                    for key in sorted(identities(value.intent) | identities(terminal))
                ),
            )
        index.executemany("INSERT INTO open VALUES(?)", ((value,) for value in open_intents))
        index.execute("COMMIT")
        index.executescript(_INDEXES)
    if directory.usage() > directory.limit:
        directory.discard(prefix)
        raise ServiceFault("journal_capacity_exceeded")
    directory.finish(partial, _index_name(prefix))
    return directory.digest(_index_name(prefix))[1]


def _copy(
    directory: ArchiveDirectory,
    storage: int,
    name: str,
    expected: Iterator[StoredEntry],
    index: sqlite3.Connection,
) -> tuple[int, str]:
    """Copy one segment. Each line must still be the record that the custodian verified."""
    partial, target = directory.create()
    source = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=storage)
    total, value = 0, hashlib.sha256()
    with os.fdopen(source, "rb") as lines, os.fdopen(target, "wb") as output:
        while line := lines.readline(MAX_FRAME + 1):
            entry = next(expected, None)
            if entry is None or canonical(entry) + b"\n" != line:
                raise ServiceFault("journal_unavailable")
            index.execute(
                "INSERT INTO entries VALUES(?,?,?,?,?)",
                (
                    entry.signed.record.sequence,
                    name,
                    total,
                    len(line),
                    bytes.fromhex(entry.signed.recordHash),
                ),
            )
            output.write(line)
            value.update(line)
            total += len(line)
    directory.finish(partial, name)
    return total, value.hexdigest()
