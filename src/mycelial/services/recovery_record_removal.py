"""Publish actual SQL removal from prepaid first-record state without private values.

The independent removal intent precedes owning deletion. Mandatory cleanup does
not call custody or acquire new quota. A missing prior intent stays a permanent
gap. Runtime publication never uses the separate event-operator identity.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.recovery_first_bound import (
    BoundRecord,
    FirstBoundCapture,
    _profile,
    _record,
    digest,
)
from mycelial.services.recovery_journal import (
    SQL_REMOVAL_KINDS,
    AppendReceipt,
    ClientProfile,
    EntityRef,
    RecordLocalRemovedCapsule,
    RecordRemovalIntent,
    RecordRemovalPlan,
    RemovedRecordPart,
    RetentionRecordKind,
    record_removal_transaction_id,
    verify_append_receipt,
)
from mycelial.services.settings import ServiceFault

CONFIGURATIONS = frozenset({"configuration_body", "event_configuration", "network_configuration"})


def _primary(record: BoundRecord, key: Any) -> bool:
    kind = record.plan.recordRef.recordKind
    return kind in SQL_REMOVAL_KINDS and not (kind == "task_input" and str(key).endswith("/input"))


def _body_exists(connection: Connection, record: BoundRecord, key: Any) -> bool:
    """Use only fixed database catalogue queries and server-generated owner keys."""
    ref = record.plan.recordRef
    if ref.recordKind == "configuration_body":
        query = "SELECT EXISTS(SELECT 1 FROM payload.definition_bodies WHERE body_id=:id)"
    elif ref.recordKind == "event_configuration":
        query = (
            "SELECT EXISTS(SELECT 1 FROM control.event_source_retention r "
            "JOIN control.event_sources s USING(principal_id,source_id,type_name,type_version) "
            "WHERE r.body_id=:id AND s.payload_schema IS NOT NULL)"
        )
    elif ref.recordKind == "network_configuration":
        query = (
            "SELECT EXISTS(SELECT 1 FROM control.network_configuration_retention r "
            "JOIN payload.capability_bodies b USING(agent_id,name,version,sha256) "
            "WHERE r.body_id=:id)"
        )
    else:
        return bool(
            connection.execute(
                text("SELECT control.retention_record_exists(:kind,:key)"),
                {"kind": ref.recordKind, "key": str(key)},
            ).scalar_one()
        )
    return bool(connection.execute(text(query), {"id": UUID(ref.recordId)}).scalar_one())


def _progress(connection: Connection, kind: RetentionRecordKind, identifier: UUID) -> Any:
    return (
        connection.execute(
            text(
                "SELECT removal_intent_receipt,removal_progress,"
                "removal_terminal_receipt,removal_gap FROM control.recovery_retention_records "
                "WHERE record_kind=:kind AND record_id=:id"
            ),
            {"kind": kind, "id": identifier},
        )
        .mappings()
        .one()
    )


def verify_removal_intent(
    profile: ClientProfile, record: BoundRecord, receipt: AppendReceipt
) -> None:
    """Reject valid receipts for another record, phase, first intent, or immutable obligation."""
    verify_append_receipt(profile, receipt)
    if record.intent is None:
        raise ServiceFault("journal_capture_pending")
    plan = RecordRemovalPlan(firstBoundPlan=record.plan, firstIntentHash=record.intent.recordHash)
    if (
        receipt.phase != "intent"
        or receipt.transactionId
        != record_removal_transaction_id(profile.authorityRef, record.plan.recordRef)
        or receipt.bindingSha256 != plan.transition_binding()
    ):
        raise ServiceFault("journal_capture_pending")


def prepare_record_removal(
    capture: FirstBoundCapture,
    record: BoundRecord,
    key: Any,
    guard: Callable[[Connection], bool],
) -> None:
    """Reserve removal before admission, or before cleanup of an existing captured body."""
    if not _primary(record, key):
        return
    ref = record.plan.recordRef
    identifier = UUID(ref.recordId)
    missing = False
    with capture.engine.begin() as connection:
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        guard(connection)
        profile = _profile(capture.path, connection)
        capture._enrollment(connection, ref.recordKind, profile)
        actual = _record(connection, ref.recordKind, identifier)
        if actual is None or actual.intent is None:
            raise ServiceFault("journal_capture_pending")
        verify_append_receipt(profile, actual.intent)
        progress = _progress(connection, ref.recordKind, identifier)
        if progress["removal_gap"]:
            raise ServiceFault("journal_capture_pending")
        if progress["removal_intent_receipt"] is not None:
            verify_removal_intent(
                profile, actual, AppendReceipt.model_validate(progress["removal_intent_receipt"])
            )
            return
        if progress["removal_progress"] is not None or (
            actual.completion is not None and not _body_exists(connection, actual, key)
        ):
            connection.execute(
                text(
                    "UPDATE control.recovery_retention_records SET removal_gap=true "
                    "WHERE record_kind=:kind AND record_id=:id"
                ),
                {"kind": ref.recordKind, "id": identifier},
            )
            connection.execute(
                text("UPDATE control.retention_health SET capture_gap=true WHERE singleton")
            )
            missing = True
        plan = RecordRemovalPlan(
            firstBoundPlan=actual.plan, firstIntentHash=actual.intent.recordHash
        )
    if missing:
        raise ServiceFault("journal_capture_pending")
    with capture._client() as client:
        intent = client.reserve_record_removal(
            RecordRemovalIntent(
                transactionId=record_removal_transaction_id(profile.authorityRef, ref),
                bindingSha256=plan.transition_binding(),
                scopes=["deletion"],
                entities=[EntityRef(family="retention_records", id=ref.recordId)],
                removalPlan=plan,
            )
        )
    with capture.engine.begin() as connection:
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        guard(connection)
        capture._enrollment(connection, ref.recordKind, _profile(capture.path, connection))
        progress = _progress(connection, ref.recordKind, identifier)
        if progress["removal_progress"] is not None or progress["removal_gap"]:
            # Custody may acknowledge after concurrent mandatory erasure. Never
            # install that late intent as independently prior removal evidence.
            raise ServiceFault("journal_capture_pending")
        connection.execute(
            text(
                "UPDATE control.recovery_retention_records "
                "SET removal_intent_receipt=CAST(:intent AS jsonb) WHERE record_kind=:kind "
                "AND record_id=:id AND removal_intent_receipt IS NULL"
            ),
            {"kind": ref.recordKind, "id": identifier, "intent": intent.model_dump_json()},
        )


class RecordRemovalCapture:
    """Retry finite actual removal proof without contacting custody from cleanup SQL."""

    def __init__(self, capture: FirstBoundCapture) -> None:
        """Use the existing protected producer and prepaid local record state."""
        self.capture = capture

    def prepare_pending(self, *, limit: int = 16) -> None:
        """Prepare migrated captured bodies while their actual private body still exists."""
        from mycelial.services.retention import (
            COMMON_CANDIDATE_ROWS_SQL,
            NETWORK_CANDIDATE_ROWS_SQL,
        )

        if not 1 <= limit <= 64:
            raise ServiceFault("invalid_request", 400)
        source = self.capture
        candidates = COMMON_CANDIDATE_ROWS_SQL
        if source.network:
            candidates += " UNION ALL " + NETWORK_CANDIDATE_ROWS_SQL
        # Only these fixed catalogue fragments select source keys. No wire value
        # selects a table, column, query fragment, or cleanup function.
        statement = text(  # noqa: S608 - only fixed catalogue SQL fragments
            "WITH bodies AS (" + candidates + ") "
            "SELECT r.record_kind,r.record_id,b.record_key "
            "FROM control.recovery_retention_records r "
            "JOIN bodies b ON b.kind=r.record_kind "
            "AND r.record_id=control.record_retention_ref(b.kind,b.record_key) "
            "WHERE r.completion IS NOT NULL AND r.removal_intent_receipt IS NULL "
            "AND r.removal_progress IS NULL AND NOT r.removal_gap "
            "AND (r.record_kind='event_configuration')=:operator "
            "ORDER BY r.record_kind,r.record_id LIMIT :limit"
        )
        with source.engine.begin() as connection:
            rows = list(
                connection.execute(
                    statement, {"operator": source.operator, "limit": limit}
                ).mappings()
            )
        for row in rows:

            def guard(connection: Connection, row: Any = row) -> bool:
                current = _record(connection, row["record_kind"], row["record_id"])
                if current is None or not _body_exists(connection, current, row["record_key"]):
                    raise ServiceFault("journal_capture_pending")
                return True

            with source.engine.begin() as connection:
                current = _record(connection, row["record_kind"], row["record_id"])
            if current is not None:
                prepare_record_removal(source, current, row["record_key"], guard)

    def publish(self, *, limit: int = 16) -> None:
        """Publish actual first terminals and removal without recreating missing intent."""
        if not 1 <= limit <= 64:
            raise ServiceFault("invalid_request", 400)
        source = self.capture
        try:
            with source.engine.begin() as connection:
                rows = list(
                    connection.execute(
                        text(
                            "SELECT record_kind,record_id FROM "
                            "control.recovery_retention_records WHERE removal_progress IS NOT NULL "
                            "AND removal_terminal_receipt IS NULL AND NOT removal_gap "
                            "AND (record_kind='event_configuration')=:operator "
                            "ORDER BY record_kind,record_id LIMIT :limit"
                        ),
                        {"operator": source.operator, "limit": limit},
                    ).mappings()
                )
            for row in rows:
                self._publish_one(row["record_kind"], row["record_id"])
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _parts(
        self, connection: Connection, kind: RetentionRecordKind, identifier: UUID
    ) -> list[BoundRecord]:
        first = _record(connection, kind, identifier)
        if first is None:
            raise ServiceFault("journal_capture_pending")
        parts = [first]
        if kind == "task_input":
            secondary = connection.execute(
                text(
                    "SELECT record_id FROM control.recovery_retention_records "
                    "WHERE record_kind='task_input' AND record_key_sha256=:key "
                    "AND completion IS NOT NULL"
                ),
                {"key": digest(f"{identifier}/input")},
            ).scalar_one_or_none()
            extra = _record(connection, kind, secondary) if secondary is not None else None
        elif kind == "broker_action":
            extra = _record(connection, "broker_result", identifier)
            if extra is not None and extra.completion is None:
                extra = None
        else:
            extra = None
        if extra is not None:
            parts.append(extra)
        return parts

    def _publish_one(self, kind: RetentionRecordKind, identifier: UUID) -> None:
        source = self.capture
        with source.engine.begin() as connection:
            progress = _progress(connection, kind, identifier)
            if (
                progress["removal_progress"] is None
                or progress["removal_intent_receipt"] is None
                or progress["removal_gap"]
            ):
                raise ServiceFault("journal_capture_pending")
            refs = [part.plan.recordRef for part in self._parts(connection, kind, identifier)]
        for ref in refs:
            source.publish(ref.recordKind, UUID(ref.recordId))
        with source.engine.begin() as connection:
            profile = _profile(source.path, connection)
            source._enrollment(connection, kind, profile)
            progress = _progress(connection, kind, identifier)
            intent = AppendReceipt.model_validate(progress["removal_intent_receipt"])
            verify_append_receipt(profile, intent)
            parts = self._parts(connection, kind, identifier)
            first = parts[0]
            if first.intent is None:
                raise ServiceFault("journal_capture_pending")
            completed: list[RemovedRecordPart] = []
            for part in parts:
                if part.intent is None or part.terminal is None or part.completion is None:
                    raise ServiceFault("journal_capture_pending")
                verify_append_receipt(profile, part.intent)
                verify_append_receipt(profile, part.terminal)
                completed.append(
                    RemovedRecordPart(
                        firstBound=part.completion, firstCommitHash=part.terminal.recordHash
                    )
                )
            capsule = RecordLocalRemovedCapsule(
                intentHash=intent.recordHash,
                removalPlan=RecordRemovalPlan(
                    firstBoundPlan=first.plan, firstIntentHash=first.intent.recordHash
                ),
                parts=completed,
                **progress["removal_progress"],
            )
            if intent.transactionId != record_removal_transaction_id(
                profile.authorityRef, first.plan.recordRef
            ) or (intent.bindingSha256 != capsule.transition_binding()):
                raise ServiceFault("journal_capture_pending")
        with source._client() as client:
            terminal = client.commit_intent(intent, capsule)
        with source.engine.begin() as connection:
            source._enrollment(connection, kind, _profile(source.path, connection))
            connection.execute(
                text(
                    "UPDATE control.recovery_retention_records "
                    "SET removal_terminal_receipt=CAST(:terminal AS jsonb) WHERE record_kind=:kind "
                    "AND record_id=:id AND removal_terminal_receipt IS NULL"
                ),
                {"kind": kind, "id": identifier, "terminal": terminal.model_dump_json()},
            )

    def pending(self) -> bool:
        """Report actual unpublished removal or a permanent gap, excluding future obligations."""
        with self.capture.engine.begin() as connection:
            return bool(
                connection.execute(
                    text(
                        "SELECT capture_gap OR EXISTS("
                        "SELECT 1 FROM control.recovery_retention_records WHERE removal_gap OR "
                        "(removal_progress IS NOT NULL AND removal_terminal_receipt IS NULL)) "
                        "FROM control.retention_health WHERE singleton"
                    )
                ).scalar_one()
            )
