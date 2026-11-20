"""Authenticate bounded configuration indexes and recheck independent current clocks.

The detached index contains only exact references and retention metadata. Each
canonical line is independently bounded; a large permitted registry never requires
parsing one enormous JSON document or increasing ordinary HTTP parsing limits.
"""

from __future__ import annotations

import hashlib
import os
import stat
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from itertools import chain
from pathlib import Path
from typing import Any, Literal
from uuid import UUID

import rfc8785
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.backup_settings import BackupSettings
from mycelial.services.database import SCHEMA_REVISION, create_pool
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body

MAX_BINDINGS = 65536
MAX_BINDING_LINE_BYTES = 4096
MAX_INDEX_BYTES = MAX_BINDINGS * MAX_BINDING_LINE_BYTES
_DIGEST = r"^[0-9a-f]{64}$"
_ID = r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"


class _Authority(BaseModel):
    """Name the independently established original configuration authority."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    kind: Literal["agent", "network", "identity"]
    id: str = Field(pattern=_ID)


class _Binding(BaseModel):
    """Keep content references separate from immutable and effective clocks."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    bodyId: str = Field(pattern=_ID)
    kind: Literal[
        "policy",
        "planning_method",
        "goal_type",
        "limits",
        "renewal_policy",
        "custom_handler",
        "capability",
        "event_source",
    ]
    name: str = Field(min_length=1, max_length=256)
    version: str = Field(min_length=1, max_length=256)
    sha256: str = Field(pattern=_DIGEST)
    authorityRef: _Authority
    firstCollectedAt: str = Field(min_length=20, max_length=40)
    originalCollectedAt: str = Field(min_length=20, max_length=40)
    originalDeleteBy: str = Field(min_length=20, max_length=40)
    deleteBy: str = Field(min_length=20, max_length=40)
    originalOwnerId: str | None = Field(default=None, pattern=_ID)
    receiverOriginalDeleteBy: str | None = Field(default=None, min_length=20, max_length=40)


class _Index(BaseModel):
    """Authenticate a fixed-name stream without archive-selected paths."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    format: Literal["configuration-bindings-jsonl-v1"]
    sha256: str = Field(pattern=_DIGEST)
    canonicalSha256: str = Field(pattern=_DIGEST)
    count: int = Field(ge=1, le=MAX_BINDINGS)
    bytes: int = Field(ge=1, le=MAX_INDEX_BYTES)


def _time(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError("timezone_required")
    return parsed.astimezone(UTC)


def _binding(value: Any) -> dict[str, Any]:
    # Preserve the original local binding's canonical wire representation.
    # Network-only fields must never become implicit null fields in old indexes.
    result = _Binding.model_validate(value).model_dump(exclude_none=True)
    original, first = _time(result["originalCollectedAt"]), _time(result["firstCollectedAt"])
    until, initial = _time(result["deleteBy"]), _time(result["originalDeleteBy"])
    if not original <= first < until <= initial:
        raise ValueError("invalid_configuration_clock")
    if ("originalOwnerId" in result) != ("receiverOriginalDeleteBy" in result):
        raise ValueError("incomplete_network_configuration_binding")
    if "receiverOriginalDeleteBy" in result:
        receiver_initial = _time(result["receiverOriginalDeleteBy"])
        if (
            result["kind"] != "capability"
            or result["authorityRef"]["kind"] != "agent"
            or not first < receiver_initial <= initial
            or until > receiver_initial
        ):
            raise ValueError("invalid_network_configuration_clock")
    return result


def write_configuration_index(
    directory: int, name: str, bindings: Iterable[dict[str, Any]], expected_canonical: str
) -> dict[str, Any] | list[Any]:
    """Write bounded canonical metadata lines to this operation's private staging file."""
    records = iter(bindings)
    first = next(records, None)
    if first is None:
        return []
    descriptor = os.open(
        name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory
    )
    succeeded = False
    try:
        seen: set[str] = set()
        digest, canonical = hashlib.sha256(), hashlib.sha256(b"[")
        total = 0
        with os.fdopen(descriptor, "wb") as stream:
            for value in chain((first,), records):
                if len(seen) >= MAX_BINDINGS:
                    raise ServiceFault("backup_configuration_limit")
                record = _binding(value)
                if record["bodyId"] in seen:
                    raise ValueError("duplicate_configuration")
                encoded = rfc8785.dumps(record)
                line = encoded + b"\n"
                total += len(line)
                if len(line) > MAX_BINDING_LINE_BYTES or total > MAX_INDEX_BYTES:
                    raise ServiceFault("backup_configuration_limit")
                if seen:
                    canonical.update(b",")
                canonical.update(encoded)
                seen.add(record["bodyId"])
                digest.update(line)
                stream.write(line)
            stream.flush()
            os.fsync(stream.fileno())
        canonical.update(b"]")
        if canonical.hexdigest() != expected_canonical:
            raise ValueError("configuration_index_changed")
        result = _Index(
            format="configuration-bindings-jsonl-v1",
            sha256=digest.hexdigest(),
            canonicalSha256=canonical.hexdigest(),
            count=len(seen),
            bytes=total,
        ).model_dump()
        succeeded = True
        return result
    except ValidationError, ValueError, TypeError:
        raise ServiceFault("invalid_backup_bindings", 400) from None
    finally:
        # Only this successful O_EXCL created the file; preserve any pre-existing
        # object when open itself fails, and remove our incomplete index on error.
        if not succeeded:
            os.unlink(name, dir_fd=directory)


def read_configuration_index(directory: int, backup_id: UUID, value: Any) -> list[dict[str, Any]]:
    """Verify the signed descriptor and every bounded line without trusting archive paths."""
    if value == []:
        return []
    try:
        index = _Index.model_validate(value)
        descriptor = os.open(
            f"{backup_id}.bindings.jsonl",
            os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
            dir_fd=directory,
        )
        with os.fdopen(descriptor, "rb") as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_size != index.bytes:
                raise ValueError("invalid_configuration_index")
            seen: set[str] = set()
            result: list[dict[str, Any]] = []
            digest, canonical = hashlib.sha256(), hashlib.sha256(b"[")
            total = 0
            while line := stream.readline(MAX_BINDING_LINE_BYTES + 1):
                total += len(line)
                if (
                    len(line) > MAX_BINDING_LINE_BYTES
                    or total > index.bytes
                    or not line.endswith(b"\n")
                    or len(result) >= index.count
                ):
                    raise ValueError("invalid_configuration_index")
                record = _binding(decode_body(line))
                encoded = rfc8785.dumps(record)
                if line != encoded + b"\n" or record["bodyId"] in seen:
                    raise ValueError("invalid_configuration_index")
                if seen:
                    canonical.update(b",")
                canonical.update(encoded)
                seen.add(record["bodyId"])
                result.append(record)
                digest.update(line)
        canonical.update(b"]")
        if (
            total != index.bytes
            or len(result) != index.count
            or digest.hexdigest() != index.sha256
            or canonical.hexdigest() != index.canonicalSha256
        ):
            raise ValueError("invalid_configuration_index")
        return result
    except ValidationError, ValueError, TypeError, ServiceFault:
        raise ServiceFault("invalid_backup_bindings", 400) from None


def _current_period(value: object, local_seconds: int, *, allow_expired: bool) -> int | None:
    """Separate content-use gates from authentication of previously recorded floors.

    Maintenance can authenticate known clocks when policy is unset or the local
    profile needs synchronisation. It never infers a new floor from that profile,
    and normal verification continues to require a configured, synchronised policy.
    """
    if value is None:
        if allow_expired:
            return None
        raise ServiceFault("backup_configuration_unavailable")
    if type(value) is not int or value < 1:
        raise ServiceFault("backup_configuration_unavailable")
    if local_seconds < value and not allow_expired:
        raise ServiceFault("configuration_policy_sync_required")
    return value


def current_configuration_deadline(
    settings: BackupSettings,
    bindings: list[dict[str, Any]],
    *,
    created: datetime,
    expires: datetime,
    now: datetime,
    allow_expired: bool = False,
) -> datetime:
    """Use independently configured current metadata, never an archive-selected authority."""
    if not bindings:
        return expires
    if settings.configuration_database is None or settings.configuration_retention_seconds is None:
        raise ServiceFault("backup_configuration_unavailable")
    if settings.authority_kind == "network":
        if settings.network_backup_profile is None:
            raise ServiceFault("backup_configuration_unavailable")
        try:
            network_bindings = [_binding(value) for value in bindings]
            if any(
                "originalOwnerId" not in value
                or "receiverOriginalDeleteBy" not in value
                or _time(value["firstCollectedAt"]) > now
                or expires > _time(value["deleteBy"])
                for value in network_bindings
            ):
                raise ValueError("invalid_network_configuration_binding")
        except ValidationError, ValueError, TypeError:
            raise ServiceFault("invalid_backup_bindings", 400) from None
        from mycelial.services.network_backup_source import NetworkBackupSource

        with NetworkBackupSource(
            settings.configuration_database,
            profile_file=Path(settings.network_backup_profile),
            recovery_journal_profile=(
                Path(settings.recovery_journal_profile)
                if settings.recovery_journal_profile is not None
                else None
            ),
        ) as source:
            return source.retention_deadline(
                network_bindings,
                configuration_seconds=settings.configuration_retention_seconds,
                created=created,
                expires=expires,
                now=now,
                allow_expired=allow_expired,
            )
    wanted: dict[str, dict[str, Any]] = {}
    for value in bindings:
        try:
            record = _binding(value)
        except ValidationError, ValueError, TypeError:
            raise ServiceFault("invalid_backup_bindings", 400) from None
        if (
            record["bodyId"] in wanted
            or "originalOwnerId" in record
            or "receiverOriginalDeleteBy" in record
            # The capture watermark precedes first MVCC snapshot acquisition.
            # A registration committed between those instants can legitimately
            # be included; its clock must still be real and no later than now.
            or _time(record["firstCollectedAt"]) > now
            or created > now
            or expires > _time(record["deleteBy"])
            or record["authorityRef"]
            != {"kind": settings.authority_kind, "id": settings.authority_id}
        ):
            raise ServiceFault("invalid_backup_bindings", 400)
        wanted[record["bodyId"]] = record
    engine = create_pool(settings.configuration_database, 1, control=False)
    try:
        with engine.connect().execution_options(isolation_level="READ COMMITTED") as connection:
            with connection.begin():
                connection.execute(text("SET TRANSACTION READ ONLY"))
                header = (
                    connection.execute(
                        text(
                            "SELECT instance_id,kind,configuration_seconds,schema_revision "
                            "FROM backup.snapshot_header"
                        )
                    )
                    .mappings()
                    .one()
                )
                if (
                    header["schema_revision"] != SCHEMA_REVISION
                    or header["kind"] != settings.authority_kind
                    or str(header["instance_id"]) != settings.authority_id
                ):
                    raise ServiceFault("backup_configuration_unavailable")
                _current_period(
                    header["configuration_seconds"],
                    settings.configuration_retention_seconds,
                    allow_expired=allow_expired,
                )
                found: set[str] = set()
                rows = connection.execution_options(yield_per=64).execute(
                    text(
                        "SELECT body_id,name,version,sha256,kind,collected_at,original_delete_by,"
                        "effective_delete_by,quarantined,configuration_seconds "
                        "FROM backup.configuration_metadata ORDER BY body_id"
                    )
                )
                try:
                    count = 0
                    for row in rows.mappings():
                        count += 1
                        if count > MAX_BINDINGS:
                            raise ServiceFault("backup_configuration_limit")
                        identifier = str(row["body_id"])
                        if identifier not in wanted:
                            continue
                        binding = wanted[identifier]
                        from mycelial.services.backup_retention_capture import (
                            require_export_capture,
                        )

                        if not allow_expired:
                            require_export_capture(
                                connection,
                                Path(settings.recovery_journal_profile)
                                if settings.recovery_journal_profile
                                else None,
                                "event_configuration"
                                if binding["kind"] == "event_source"
                                else "configuration_body",
                                UUID(identifier),
                            )
                        current_seconds = _current_period(
                            row["configuration_seconds"],
                            settings.configuration_retention_seconds,
                            allow_expired=allow_expired,
                        )
                        if (
                            row["quarantined"]
                            or any(
                                row[key] != binding[key]
                                for key in ("name", "version", "sha256", "kind")
                            )
                            or row["collected_at"] != _time(binding["firstCollectedAt"])
                            or row["collected_at"] != _time(binding["originalCollectedAt"])
                            or row["original_delete_by"] != _time(binding["originalDeleteBy"])
                            or not isinstance(row["effective_delete_by"], datetime)
                        ):
                            raise ServiceFault("backup_configuration_unavailable")
                        bound = min(
                            row["original_delete_by"],
                            row["effective_delete_by"],
                        )
                        if current_seconds is not None:
                            bound = min(
                                bound, row["collected_at"] + timedelta(seconds=current_seconds)
                            )
                        if bound <= now and not allow_expired:
                            raise ServiceFault("backup_expired", 410)
                        expires = min(expires, bound)
                        found.add(identifier)
                finally:
                    rows.close()
                if found != set(wanted):
                    raise ServiceFault("backup_configuration_unavailable")
        return expires
    except SQLAlchemyError:
        raise ServiceFault("backup_configuration_unavailable") from None
    finally:
        engine.dispose()
