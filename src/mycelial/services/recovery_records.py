"""Bind explicit finite-catalogue owners to independently planned first retention.

These helpers never select received table names, replay callbacks, or contact
custody from an owning SQL transaction. Business authorization stays with owners.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, text

from mycelial.services.recovery_first_bound import (
    FirstBoundCapture,
    _record,
    digest,
    record_id,
    require_first_bound,
)
from mycelial.services.recovery_journal import RETENTION_RECORD_ROLES, RetentionRecordKind
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore


@dataclass(frozen=True)
class RecordAdmission:
    """Describe one server-selected private record before its owning transaction."""

    kind: RetentionRecordKind
    key: str
    binding: str
    maximum_bytes: int = 1048576
    source_bounds: tuple[datetime, ...] = ()
    source_bindings: Any = None

    def identifier(self, store: ControlStore) -> UUID:
        """Use actual UUID keys and deterministic UUIDs for fixed composite keys."""
        try:
            value = UUID(self.key)
            if value.version == 4:
                return value
        except ValueError:
            pass
        return record_id(self.kind, store.settings.instance_id, self.key)


def prepare_records(
    store: ControlStore,
    records: Sequence[RecordAdmission],
    guard: Callable[[Connection], None],
) -> None:
    """Reserve finite records outside owning SQL after current owner authorization."""
    capture = FirstBoundCapture(store)
    for record in records:

        def authorize(connection: Connection, item: RecordAdmission = record) -> bool:
            guard(connection)
            return bool(
                connection.execute(
                    text("SELECT control.retention_record_exists(:kind,:key)"),
                    {"kind": item.kind, "key": item.key},
                ).scalar_one()
            )

        capture.prepare(
            record.kind,
            record.identifier(store),
            record.key,
            record.binding,
            record.maximum_bytes,
            guard=authorize,
            source_bounds=record.source_bounds,
            source_bindings=record.source_bindings,
        )


def complete_record(
    store: ControlStore,
    connection: Connection,
    kind: RetentionRecordKind,
    key: str,
    content: bytes,
    metadata: Any,
    *,
    until: datetime | None = None,
) -> datetime | None:
    """Commit exact encoded private bytes and provenance with their first proposal."""
    identifier = RecordAdmission(kind, key, digest(None)).identifier(store)
    record = _record(connection, kind, identifier)
    if record is None:
        if connection.execute(
            text("SELECT 1 FROM control.recovery_retention_enrollment WHERE record_kind=:kind"),
            {"kind": kind},
        ).scalar_one_or_none():
            raise ServiceFault("journal_capture_pending")
        return until
    return FirstBoundCapture(store).complete(connection, record, content, metadata, until=until)


def publish_records(store: ControlStore, records: Sequence[RecordAdmission]) -> None:
    """Require actual signed completion before acknowledgement outside owning SQL."""
    capture = FirstBoundCapture(store)
    for record in records:
        capture.publish(record.kind, record.identifier(store))


def require_record(
    store: ControlStore,
    connection: Connection,
    kind: RetentionRecordKind,
    key: str,
) -> None:
    """Require signed first facts and current policy using the first collection clock."""
    if connection.execute(
        text("SELECT capture_gap FROM control.retention_health WHERE singleton")
    ).scalar_one():
        raise ServiceFault("journal_capture_pending")
    identifier = RecordAdmission(kind, key, digest(None)).identifier(store)
    record = require_first_bound(store, connection, kind, identifier)
    if record is None:
        return
    if record.completion is None:
        raise ServiceFault("journal_capture_pending")
    role = RETENTION_RECORD_ROLES[kind]
    seconds = connection.execute(
        text(
            "SELECT CASE :role WHEN 'input' THEN input_seconds WHEN 'result' THEN result_seconds "
            "WHEN 'knowledge' THEN knowledge_seconds WHEN 'history' THEN history_seconds "
            "ELSE configuration_seconds END FROM control.retention_policy WHERE singleton"
        ),
        {"role": role},
    ).scalar_one()
    local = FirstBoundCapture(store).periods[role]
    if seconds is None or local is None:
        raise ServiceFault("retention_unavailable")
    until = min(
        datetime.fromisoformat(record.completion.effectiveDeleteBy),
        datetime.fromisoformat(record.plan.collectedAt)
        + timedelta(seconds=min(int(seconds), local)),
    )
    now = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
    if now >= until:
        raise ServiceFault("content_expired", 410)


def mark_record_gap(connection: Connection) -> None:
    """Use preallocated monotonic bookkeeping when a mandatory denial cannot capture."""
    connection.execute(text("UPDATE control.retention_health SET capture_gap=true WHERE singleton"))
