"""Capture bounded control state under an actual offline database fence.

The protected operator disables new source connections and terminates existing
ones before the read-only exporter starts its snapshot. Failure leaves that
fence in place. The resulting private artifact still needs independent custody
registration; neither a source file nor its hash establishes capture coverage.
"""

from __future__ import annotations

import hashlib
import os
import stat
import time
from collections.abc import Generator, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.control_exports import (
    CONTROL_TABLES,
    TABLE_SET_VERSION,
    control_json_value,
    validate_control_exporter,
)
from mycelial.services.database import create_pool
from mycelial.services.recovery_journal import (
    AuthorityRef,
    BaselineFence,
    BaselineHeader,
    BaselineManifest,
    JournalCheckpoint,
    secure_directory,
)
from mycelial.services.restore_records import catalog_families, validate_control_record
from mycelial.services.settings import DatabaseSettings, ServiceFault
from mycelial.services.wire import decode_body

MAX_BYTES = 134217728
MAX_ROWS = 100000
MAX_ROW_BYTES = 1048576
MAX_SECONDS = 300
STATE_DOMAIN = b"mycelial-recovery-baseline-state-v1\x00"
_TABLES = tuple(sorted(CONTROL_TABLES))
_ORDER = {name: order.split(",") for name, _, order in _TABLES}
_RANK = {name: rank for rank, (name, _, _) in enumerate(_TABLES)}
_MANIFEST_FIELDS = {"rows", "recordBytes", "recordsSha256", "stateRoot", "familyCounts"}


@dataclass(frozen=True)
class FencedBaseline:
    """Describe a validated private artifact; it grants no executable authority."""

    path: Path
    manifest: BaselineManifest
    file_sha256: str
    _identity: tuple[int, ...] = field(repr=False)

    def read_chunk(self, offset: int, limit: int) -> bytes:
        """Read a finite range only while the privately held validated file is unchanged."""
        if (
            type(offset) is not int
            or type(limit) is not int
            or not 0 <= offset <= self._identity[2]
            or not 1 <= limit <= 262144
        ):
            raise ServiceFault("baseline_invalid_range", 400)
        try:
            descriptor = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                if _file_state(descriptor) != self._identity:
                    raise ServiceFault("baseline_changed", 400)
                value = os.pread(descriptor, limit, offset)
                if _file_state(descriptor) != self._identity or (
                    not value and offset < self._identity[2]
                ):
                    raise ServiceFault("baseline_changed", 400)
                return value
            finally:
                os.close(descriptor)
        except OSError:
            raise ServiceFault("baseline_unavailable") from None

    def iter_records(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield tentative safe DTOs; callers commit only after full consumption.

        The final hash must still match the validated artifact. A stopped or
        failed iterator is not a complete snapshot and cannot establish a root.
        """
        try:
            yield from _consume(self.path, expected_sha256=self.file_sha256)
        except OSError, ValueError, KeyError, TypeError, ValidationError:
            raise ServiceFault("baseline_invalid_stream", 400) from None


def _file_state(descriptor: int) -> tuple[int, int, int, int, int]:
    info = os.fstat(descriptor)
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.getuid()
        or stat.S_IMODE(info.st_mode) != 0o600
        or info.st_nlink != 1
        or not 1 <= info.st_size <= MAX_BYTES
    ):
        raise ServiceFault("baseline_invalid_file", 400)
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _consume(
    path: Path, *, expected_sha256: str | None = None
) -> Generator[tuple[str, dict[str, Any]], None, FencedBaseline]:
    started = time.monotonic()
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        before = _file_state(descriptor)
        total, record_bytes, rows, rank = 0, 0, 0, -1
        file_hash, record_hash = hashlib.sha256(), hashlib.sha256()
        state_hash = hashlib.sha256(STATE_DOMAIN)
        counts: dict[str, int] = {}
        keys: set[bytes] = set()
        header = None
        manifest = None
        with os.fdopen(descriptor, "rb", closefd=False) as source:
            while line := source.readline(MAX_ROW_BYTES + 1):
                total += len(line)
                if (
                    time.monotonic() - started > MAX_SECONDS
                    or total > MAX_BYTES
                    or len(line) > MAX_ROW_BYTES
                    or not line.endswith(b"\n")
                    or manifest is not None
                ):
                    raise ServiceFault("baseline_invalid_stream", 400) from None
                frame = decode_body(line)
                if rfc8785.dumps(frame) + b"\n" != line:
                    raise ServiceFault("baseline_invalid_stream", 400)
                file_hash.update(line)
                if header is None:
                    if set(frame) != {"kind", "header"} or frame["kind"] != "baseline_header":
                        raise ServiceFault("baseline_invalid_stream", 400)
                    header = BaselineHeader.model_validate(frame["header"])
                    counts = dict.fromkeys(catalog_families(header.schemaRevision), 0)
                elif frame.get("kind") == "baseline_manifest":
                    if set(frame) != {"kind", "manifest"}:
                        raise ServiceFault("baseline_invalid_stream", 400)
                    manifest = BaselineManifest.model_validate(frame["manifest"])
                    if (
                        manifest.model_dump(exclude=_MANIFEST_FIELDS) != header.model_dump()
                        or manifest.rows != rows
                        or manifest.recordBytes != record_bytes
                        or manifest.recordsSha256 != record_hash.hexdigest()
                        or manifest.stateRoot != state_hash.hexdigest()
                        or manifest.familyCounts != counts
                    ):
                        raise ServiceFault("baseline_invalid_stream", 400)
                    continue
                else:
                    if set(frame) != {"family", "record"} or frame["family"] not in counts:
                        raise ServiceFault("baseline_invalid_stream", 400)
                    family = frame["family"]
                    if _RANK[family] < rank or rows >= MAX_ROWS:
                        raise ServiceFault("baseline_invalid_stream", 400)
                    rank = _RANK[family]
                    record = validate_control_record(family, frame["record"])
                    key = hashlib.sha256(
                        rfc8785.dumps([family, [record[column] for column in _ORDER[family]]])
                    ).digest()
                    if key in keys:
                        raise ServiceFault("baseline_duplicate_record", 400)
                    keys.add(key)
                    rows += 1
                    counts[family] += 1
                    if family == "instance" and (
                        record["instance_id"] != header.authorityRef.id
                        or record["kind"] != header.authorityRef.kind
                    ):
                        raise ServiceFault("baseline_identity_mismatch", 403)
                    state_hash.update(line)
                    record_hash.update(line)
                    record_bytes += len(line)
                    yield family, record
                    continue
                record_hash.update(line)
                record_bytes += len(line)
        if (
            manifest is None
            or total != before[2]
            or _file_state(descriptor) != before
            or (expected_sha256 is not None and file_hash.hexdigest() != expected_sha256)
        ):
            raise ServiceFault("baseline_invalid_stream", 400)
        return FencedBaseline(path, manifest, file_hash.hexdigest(), before)
    finally:
        os.close(descriptor)


def read_fenced_baseline(path: Path) -> FencedBaseline:
    """Validate the complete immutable artifact before returning its manifest/hash."""
    try:
        records = _consume(path)
        while True:
            try:
                next(records)
            except StopIteration as complete:
                result = complete.value
                if not isinstance(result, FencedBaseline):
                    raise ServiceFault("baseline_invalid_stream", 400) from None
                return result
    except OSError, ValueError, KeyError, TypeError, ValidationError:
        raise ServiceFault("baseline_invalid_stream", 400) from None


def database_fingerprint(
    admin: Connection, database: str, authority: AuthorityRef
) -> tuple[int, bool, str]:
    """Name the exact cluster, database and authority without storing their names."""
    row = admin.execute(
        text("SELECT oid,datallowconn FROM pg_database WHERE datname=:name"), {"name": database}
    ).one_or_none()
    if row is None:
        raise ServiceFault("baseline_identity_mismatch", 403)
    system = admin.execute(
        text("SELECT system_identifier::text FROM pg_control_system()")
    ).scalar_one()
    fingerprint = hashlib.sha256(
        rfc8785.dumps(
            {
                "authorityRef": authority.model_dump(),
                "system": system,
                "database": database,
                "oid": row[0],
            }
        )
    ).hexdigest()
    return row[0], row[1], fingerprint


def _freeze(admin: Connection, database: str, oid: int, exporter_pid: int) -> datetime:
    # The identifier comes from the operator profile and is quoted by the driver;
    # no archive field selects a database, relation, path or SQL fragment.
    quoted = admin.dialect.identifier_preparer.quote(database)
    admin.execute(text(f"ALTER DATABASE {quoted} ALLOW_CONNECTIONS false"))  # noqa: S608
    deadline = time.monotonic() + 5
    while True:
        pids = (
            admin.execute(
                text("SELECT pid FROM pg_stat_activity WHERE datid=:oid AND pid<>:exporter"),
                {"oid": oid, "exporter": exporter_pid},
            )
            .scalars()
            .all()
        )
        if not pids:
            break
        if len(pids) > 1024 or time.monotonic() > deadline:
            raise ServiceFault("baseline_source_not_fenced")
        for pid in pids:
            admin.execute(text("SELECT pg_terminate_backend(:pid)"), {"pid": pid})
        time.sleep(0.02)
    prepared = admin.execute(
        text("SELECT count(*) FROM pg_prepared_xacts WHERE database=:name"), {"name": database}
    ).scalar_one()
    if prepared:
        raise ServiceFault("baseline_prepared_transactions")
    observed_at = admin.execute(text("SELECT clock_timestamp()")).scalar_one()
    if not isinstance(observed_at, datetime):
        raise ServiceFault("baseline_source_not_fenced")
    return observed_at.astimezone(UTC)


def _frames(connection: Connection) -> Iterator[tuple[str, bytes]]:
    """Read each safe control row once, in the fixed order of the table set."""
    for family, columns, order in _TABLES:
        result = connection.execute(
            text(f"SELECT {columns} FROM backup.{family} ORDER BY {order}"),  # noqa: S608 -- fixed catalogue only.
            execution_options={"yield_per": 64},
        )
        try:
            for row in result.mappings():
                record = validate_control_record(family, control_json_value(dict(row)))
                frame = rfc8785.dumps({"family": family, "record": record}) + b"\n"
                if len(frame) > MAX_ROW_BYTES:
                    raise ServiceFault("baseline_capacity_exceeded")
                yield family, frame
        finally:
            result.close()


def require_unchanged_source(connection: Connection, baseline: FencedBaseline) -> None:
    """Refuse a source that ran after this baseline, even without a new record.

    The view of the sign-in proofs leaves out a proof when its time ends, also in a stopped
    source. So a proof of the baseline can be absent, but only when its time has ended.
    """
    started = time.monotonic()
    ended: list[datetime] = []
    present = _frames(connection)
    current = next(present, None)
    for family, record in baseline.iter_records():
        if time.monotonic() - started > MAX_SECONDS:
            raise ServiceFault("epoch_source_changed", 409)
        frame = rfc8785.dumps({"family": family, "record": record}) + b"\n"
        if current == (family, frame):
            current = next(present, None)
        elif family == "proof_replay":
            ended.append(datetime.fromisoformat(record["retain_until"]))
        else:
            raise ServiceFault("epoch_source_changed", 409)
    if current is not None or (
        ended and max(ended) > connection.execute(text("SELECT clock_timestamp()")).scalar_one()
    ):
        raise ServiceFault("epoch_source_changed", 409)


def _write_snapshot(
    connection: Connection, directory: int, filename: str, header: BaselineHeader
) -> None:
    temporary = f".{uuid4()}.part"
    descriptor = os.open(
        temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory
    )
    try:
        started = time.monotonic()
        rows, record_bytes = 0, 0
        counts = dict.fromkeys(catalog_families(header.schemaRevision), 0)
        record_hash, state_hash = hashlib.sha256(), hashlib.sha256(STATE_DOMAIN)
        with os.fdopen(descriptor, "wb", closefd=False) as output:
            prefix = (
                rfc8785.dumps({"kind": "baseline_header", "header": header.model_dump()}) + b"\n"
            )
            output.write(prefix)
            record_bytes += len(prefix)
            record_hash.update(prefix)
            for family, frame in _frames(connection):
                rows += 1
                record_bytes += len(frame)
                if (
                    rows > MAX_ROWS
                    or record_bytes > MAX_BYTES
                    or time.monotonic() - started > MAX_SECONDS
                ):
                    raise ServiceFault("baseline_capacity_exceeded")
                counts[family] += 1
                record_hash.update(frame)
                state_hash.update(frame)
                output.write(frame)
            manifest = BaselineManifest(
                **header.model_dump(),
                rows=rows,
                recordBytes=record_bytes,
                recordsSha256=record_hash.hexdigest(),
                stateRoot=state_hash.hexdigest(),
                familyCounts=counts,
            )
            trailer = (
                rfc8785.dumps({"kind": "baseline_manifest", "manifest": manifest.model_dump()})
                + b"\n"
            )
            if record_bytes + len(trailer) > MAX_BYTES:
                raise ServiceFault("baseline_capacity_exceeded")
            output.write(trailer)
            output.flush()
            os.fsync(output.fileno())
        # Link rather than replace: a retry/race cannot overwrite the first
        # snapshot identity and clocks, even when publication replies are lost.
        os.link(
            temporary, filename, src_dir_fd=directory, dst_dir_fd=directory, follow_symlinks=False
        )
        os.unlink(temporary, dir_fd=directory)
        os.fsync(directory)
    finally:
        os.close(descriptor)
        try:
            os.unlink(temporary, dir_fd=directory)
        except FileNotFoundError:
            pass


def capture_fenced_baseline(
    *,
    operator: DatabaseSettings,
    exporter: DatabaseSettings,
    authority: AuthorityRef,
    checkpoint: JournalCheckpoint,
    directory: Path,
    enrollment_id: UUID,
) -> FencedBaseline:
    """Fence the actual source and stream safe control DTOs with no body collection.

    The checkpoint comes from the operator's authenticated JournalClient call.
    Independent registration must still match its head against actual custody.
    This SDK never resumes source writers, asserts complete coverage, or treats
    a database disconnection as evidence that workers/external effects stopped.
    """
    if (
        not isinstance(enrollment_id, UUID)
        or enrollment_id.version != 4
        or authority != checkpoint.authorityRef
        or authority.kind not in {"agent", "network"}
        or operator.name == exporter.name
        or operator.role == exporter.role
        or (operator.host, operator.port, operator.ca_file)
        != (exporter.host, exporter.port, exporter.ca_file)
    ):
        raise ServiceFault("baseline_identity_mismatch", 403)
    admin_pool, read_pool = (
        create_pool(operator, 1, control=False),
        create_pool(exporter, 1, control=False),
    )
    target = secure_directory(directory)
    filename = f"{enrollment_id}.baseline.jsonl"
    path = directory / filename
    try:
        with admin_pool.connect().execution_options(isolation_level="AUTOCOMMIT") as admin:
            oid, allowed, fingerprint = database_fingerprint(admin, exporter.name, authority)
            if path.exists():
                prior = read_fenced_baseline(path)
                if (
                    allowed
                    or prior.manifest.enrollmentId != str(enrollment_id)
                    or prior.manifest.authorityRef != authority
                    or prior.manifest.fence.databaseSha256 != fingerprint
                    or (
                        prior.manifest.streamId,
                        prior.manifest.epoch,
                        prior.manifest.headSequence,
                        prior.manifest.headHash,
                    )
                    != (
                        checkpoint.streamId,
                        checkpoint.epoch,
                        checkpoint.headSequence,
                        checkpoint.headHash,
                    )
                ):
                    raise ServiceFault("baseline_conflict", 409)
                return prior
            if not allowed:
                raise ServiceFault("baseline_source_not_available")
            with read_pool.connect() as connection:
                before = validate_control_exporter(connection)
                if (before["kind"], str(before["instance_id"])) != (authority.kind, authority.id):
                    raise ServiceFault("baseline_identity_mismatch", 403)
                label = "mycelial-baseline-" + uuid4().hex
                pid = connection.execute(
                    text("SELECT pg_backend_pid(),set_config('application_name',:label,false)"),
                    {"label": label},
                ).one()[0]
                connection.commit()
                actual = admin.execute(
                    text(
                        "SELECT count(*) FROM pg_stat_activity WHERE pid=:pid AND datid=:oid "
                        "AND usename=:role AND application_name=:label"
                    ),
                    {"pid": pid, "oid": oid, "role": exporter.role, "label": label},
                ).scalar_one()
                if actual != 1:
                    raise ServiceFault("baseline_identity_mismatch", 403)
                fenced_at = _freeze(admin, exporter.name, oid, pid)
                connection = connection.execution_options(isolation_level="REPEATABLE READ")
                with connection.begin():
                    connection.execute(text("SET TRANSACTION READ ONLY"))
                    connection.execute(text("SET LOCAL idle_in_transaction_session_timeout='30s'"))
                    observed = validate_control_exporter(connection)
                    if (observed["kind"], str(observed["instance_id"])) != (
                        authority.kind,
                        authority.id,
                    ):
                        raise ServiceFault("baseline_identity_mismatch", 403)
                    header = BaselineHeader(
                        enrollmentId=str(enrollment_id),
                        authorityRef=authority,
                        streamId=checkpoint.streamId,
                        epoch=checkpoint.epoch,
                        headSequence=checkpoint.headSequence,
                        headHash=checkpoint.headHash,
                        checkpointRevision=checkpoint.checkpointRevision,
                        schemaRevision=observed["schema_revision"],
                        tableSetVersion=f"{authority.kind}-{TABLE_SET_VERSION}",
                        fence=BaselineFence(
                            databaseSha256=fingerprint, fencedAt=fenced_at.isoformat()
                        ),
                    )
                    _write_snapshot(connection, target, filename, header)
        return read_fenced_baseline(path)
    except SQLAlchemyError, OSError:
        raise ServiceFault("baseline_capture_unavailable") from None
    finally:
        os.close(target)
        read_pool.dispose()
        admin_pool.dispose()
