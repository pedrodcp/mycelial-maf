"""Publish original-content retention floors without blocking restrictive local expiry.

The protected operator supplies a stable operation ID and a separate registered
producer profile. Immutable SQL proposals precede external I/O. Covered floors
receive independent intent before SQL and terminal custody before success. A
custody outage applies restrictive local periods and records an irreversible gap;
a retry never relabels that later observation as independently prior intent.
Other families affected by the existing SQL policy remain outside this coverage.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

import rfc8785
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.database import require_schema
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    JournalClient,
    OriginalRetentionFloorCapsule,
    RetentionFloorIntentRequest,
    protected_json,
    retention_floor_transaction_id,
)
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore, charge

MAX_OPERATIONS = 4096
OPERATION_BYTES = 16384
MAX_REVISION = 9007199254740991


class _Periods(BaseModel):
    """Bind all desired periods, including changes outside the covered original family."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    input_seconds: int = Field(ge=1, le=2147483647)
    result_seconds: int = Field(ge=1, le=2147483647)
    knowledge_seconds: int = Field(ge=1, le=2147483647)
    history_seconds: int = Field(ge=1, le=2147483647)
    configuration_seconds: int | None = Field(ge=1, le=2147483647)

    @classmethod
    def desired(cls, settings: ServiceSettings) -> _Periods:
        return cls(
            input_seconds=settings.input_retention_seconds,
            result_seconds=settings.result_retention_seconds,
            knowledge_seconds=settings.knowledge_retention_seconds,
            history_seconds=settings.history_retention_seconds,
            configuration_seconds=settings.configuration_retention_seconds,
        )


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class _Operation:
    operation_id: UUID
    transaction_id: UUID
    request_binding: str
    before_revision: int
    after_revision: int
    target: _Periods
    capsule: OriginalRetentionFloorCapsule | None
    intent: AppendReceipt | None
    terminal: AppendReceipt | None
    applied_revision: int | None
    local_gap: bool


def _restrictive_periods(current: _Periods, desired: _Periods) -> _Periods:
    """Select only shorter configured ceilings, preserving an existing finite ceiling."""
    values = current.model_dump()
    for name in _Periods.model_fields:
        proposed, existing = getattr(desired, name), getattr(current, name)
        if proposed is not None and (existing is None or proposed < existing):
            values[name] = proposed
    return _Periods.model_validate(values)


def floor_capture_pending(store: ControlStore) -> bool:
    """Report owning operator uncertainty locally without contacting independent custody."""
    if store.settings.kind != "agent":
        return False
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        return bool(
            connection.execute(text("SELECT control.file_floor_capture_pending(NULL)")).scalar_one()
        )


def _profile(path: Path) -> _Profile:
    try:
        value = ClientProfile.model_validate(protected_json(path, 65536))
        digest = hashlib.sha256(rfc8785.dumps(value.model_dump())).hexdigest()
        return _Profile(path, value, digest)
    except OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _source(connection: Connection, settings: ServiceSettings, profile: _Profile) -> None:
    """Bind actual SQL authority, owner, privileged role and current protected profile."""
    require_schema(connection, runtime=False)
    connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
    actual = connection.execute(
        text("SELECT kind,instance_id::text,owner_id::text FROM control.instance WHERE singleton")
    ).one()
    role, database = connection.execute(text("SELECT current_user,current_database()")).one()
    if (
        settings.kind != "agent"
        or tuple(actual) != (settings.kind, settings.instance_id, settings.owner_id)
        or (profile.value.authorityRef.kind, profile.value.authorityRef.id) != actual[:2]
        or role != settings.database.role
        or database != settings.database.name
        or _profile(profile.path).sha256 != profile.sha256
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    # The operation tables have no runtime grants. Also reject reusing an enrolled
    # original-collection producer even if an operator copied its credential.
    collection_services = (
        connection.execute(
            text(
                "SELECT service_id::text FROM control.recovery_collection_enrollment "
                "WHERE singleton "
                "UNION SELECT service_id::text FROM control.recovery_file_collection_enrollment "
                "WHERE singleton"
            )
        )
        .scalars()
        .all()
    )
    if profile.value.serviceId in collection_services:
        raise ServiceFault("journal_identity_mismatch", 403)
    recorded = connection.execute(
        text(
            "SELECT profile_sha256,database_role,source_uid FROM "
            "control.recovery_retention_floor_enrollment WHERE singleton"
        )
    ).one_or_none()
    if recorded is not None and tuple(recorded) != (profile.sha256, role, os.getuid()):
        raise ServiceFault("journal_identity_mismatch", 403)


def _current(connection: Connection) -> tuple[int, _Periods]:
    row = (
        connection.execute(
            text(
                "SELECT revision,input_seconds,result_seconds,knowledge_seconds,history_seconds,"
                "configuration_seconds FROM control.retention_policy WHERE singleton"
            )
        )
        .mappings()
        .one()
    )
    return int(row["revision"]), _Periods.model_validate(
        {key: row[key] for key in _Periods.model_fields}
    )


def _binding(settings: ServiceSettings, operation: UUID, periods: _Periods) -> str:
    return hashlib.sha256(
        rfc8785.dumps(
            {
                "kind": "original_retention_policy_request",
                "operationId": str(operation),
                "authorityRef": {"kind": settings.kind, "id": settings.instance_id},
                "ownerId": settings.owner_id,
                "desiredPeriods": periods.model_dump(),
            }
        )
    ).hexdigest()


def _load(connection: Connection, operation: UUID, binding: str) -> _Operation | None:
    row = (
        connection.execute(
            text(
                "SELECT * FROM control.recovery_retention_floor_operations WHERE operation_id=:id"
            ),
            {"id": operation},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    if row["request_binding_sha256"] != binding:
        raise ServiceFault("conflict", 409)
    try:
        capsule = (
            OriginalRetentionFloorCapsule.model_validate(row["capsule"])
            if row["capsule"] is not None
            else None
        )
        intent = (
            AppendReceipt.model_validate(row["intent_receipt"])
            if row["intent_receipt"] is not None
            else None
        )
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None
        )
        if capsule is not None and (
            capsule.operationId != str(operation)
            or capsule.requestBindingSha256 != binding
            or capsule.beforeRetentionRevision != row["before_revision"]
            or capsule.afterRetentionRevision != row["after_revision"]
        ):
            raise ValueError
        if intent is not None and (
            capsule is None
            or intent.phase != "intent"
            or intent.transactionId != str(row["transaction_id"])
            or intent.bindingSha256 != capsule.transition_binding()
        ):
            raise ValueError
        if terminal is not None and (
            intent is None
            or terminal.phase != "commit"
            or terminal.transactionId != intent.transactionId
            or terminal.bindingSha256 != intent.bindingSha256
            or terminal.authorityRef != intent.authorityRef
            or terminal.streamId != intent.streamId
            or terminal.epoch != intent.epoch
            or terminal.sequence <= intent.sequence
        ):
            raise ValueError
        return _Operation(
            operation,
            row["transaction_id"],
            binding,
            row["before_revision"],
            row["after_revision"],
            _Periods.model_validate(row["desired_periods"]),
            capsule,
            intent,
            terminal,
            row["applied_revision"],
            row["local_gap"],
        )
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _propose(
    connection: Connection,
    settings: ServiceSettings,
    profile: _Profile,
    operation: UUID,
    binding: str,
    desired: _Periods,
) -> _Operation:
    """Commit immutable local proposal/enrollment before any independent reservation."""
    prior = _load(connection, operation, binding)
    if prior is not None:
        return prior
    revision, current = _current(connection)
    changed = current != desired
    if changed and revision >= MAX_REVISION:
        raise ServiceFault("retention_revision_exhausted")
    after = revision + int(changed)
    floors = [
        {"contentClass": name, "maximumSeconds": getattr(desired, name + "_seconds")}
        for name in ("input", "knowledge", "result")
        if getattr(desired, name + "_seconds") < getattr(current, name + "_seconds")
    ]
    capsule = (
        OriginalRetentionFloorCapsule.model_validate(
            {
                "kind": "original_retention_floor",
                "intentHash": "0" * 64,
                "operationId": str(operation),
                "requestBindingSha256": binding,
                "beforeRetentionRevision": revision,
                "afterRetentionRevision": after,
                "coveredThroughRetentionRevision": revision,
                "floors": floors,
                "family": "original_and_file_collection",
            }
        )
        if floors
        else None
    )
    transaction = UUID(retention_floor_transaction_id(profile.value.authorityRef, str(operation)))
    if (
        connection.execute(
            text("SELECT count(*) FROM control.recovery_retention_floor_operations")
        ).scalar_one()
        >= MAX_OPERATIONS
    ):
        raise ServiceFault("journal_capacity_exceeded", 429)
    charge(connection, OPERATION_BYTES, 0, safety=True, admission=False)
    connection.execute(
        text(
            "INSERT INTO control.recovery_retention_floor_enrollment "
            "(singleton,profile_sha256,authority_id,owner_id,stream_id,epoch,service_id,"
            "database_role,source_uid) VALUES(true,:digest,:authority,:owner,:stream,:epoch,"
            ":service,current_user,:uid) ON CONFLICT(singleton) DO NOTHING"
        ),
        {
            "digest": profile.sha256,
            "authority": UUID(settings.instance_id),
            "owner": UUID(str(settings.owner_id)),
            "stream": UUID(profile.value.streamId),
            "epoch": profile.value.epoch,
            "service": UUID(profile.value.serviceId),
            "uid": os.getuid(),
        },
    )
    connection.execute(
        text(
            "INSERT INTO control.recovery_retention_floor_operations "
            "(operation_id,transaction_id,request_binding_sha256,before_revision,after_revision,"
            "desired_periods,capsule) VALUES(:id,:transaction,:binding,:before,:after,"
            "CAST(:periods AS jsonb),CAST(:capsule AS jsonb))"
        ),
        {
            "id": operation,
            "transaction": transaction,
            "binding": binding,
            "before": revision,
            "after": after,
            "periods": desired.model_dump_json(),
            "capsule": capsule.model_dump_json() if capsule is not None else None,
        },
    )
    result = _load(connection, operation, binding)
    if result is None:
        raise ServiceFault("journal_capture_pending")
    return result


def _apply(
    engine: Engine,
    settings: ServiceSettings,
    profile: _Profile,
    operation: _Operation,
    *,
    intent: AppendReceipt | None,
    gap: bool,
) -> _Operation:
    """Atomically tie a specific typed proposal and exact SQL transaction to policy writes."""
    with engine.begin() as connection:
        _source(connection, settings, profile)
        prior = _load(connection, operation.operation_id, operation.request_binding)
        if prior is None:
            raise ServiceFault("journal_capture_pending")
        if prior.applied_revision is not None:
            return prior
        revision, current = _current(connection)
        if revision != prior.before_revision:
            # The reserved before/after boundary must never be rebased silently.
            raise ServiceFault("collection_policy_changed", 409)
        target = prior.target
        if gap:
            # Custody unavailability cannot turn a mixed request into an
            # unjournaled increase. Only restrictive changes apply locally.
            target = _restrictive_periods(current, target)
        applied = revision + int(current != target)
        connection.execute(
            text(
                "UPDATE control.recovery_retention_floor_operations SET intent_receipt="
                "CAST(:intent AS jsonb),local_gap=:gap,applied_periods=CAST(:periods AS jsonb),"
                "applied_revision=:revision,mutation_xid=pg_current_xact_id()::text "
                "WHERE operation_id=:id AND applied_revision IS NULL"
            ),
            {
                "id": prior.operation_id,
                "intent": intent.model_dump_json() if intent else None,
                "gap": gap,
                "periods": target.model_dump_json(),
                "revision": applied,
            },
        )
        connection.execute(
            text(
                "UPDATE control.retention_policy SET input_seconds=:input_seconds,"
                "result_seconds=:result_seconds,knowledge_seconds=:knowledge_seconds,"
                "history_seconds=:history_seconds,configuration_seconds=:configuration_seconds "
                "WHERE singleton"
            ),
            target.model_dump(),
        )
        actual, _ = _current(connection)
        if actual != applied:
            raise ServiceFault("journal_capture_pending")
        result = _load(connection, prior.operation_id, prior.request_binding)
        if result is None:
            raise ServiceFault("journal_capture_pending")
        return result


def _publish(
    engine: Engine,
    settings: ServiceSettings,
    profile: _Profile,
    client: JournalClient,
    operation: _Operation,
) -> None:
    if operation.intent is None or operation.capsule is None or operation.local_gap:
        raise ServiceFault("journal_capture_pending")
    capsule = operation.capsule.model_copy(update={"intentHash": operation.intent.recordHash})
    terminal = client.commit_intent(operation.intent, capsule)
    with engine.begin() as connection:
        _source(connection, settings, profile)
        connection.execute(
            text(
                "UPDATE control.recovery_retention_floor_operations SET terminal_receipt="
                "CAST(:receipt AS jsonb) WHERE operation_id=:id AND terminal_receipt IS NULL"
            ),
            {"id": operation.operation_id, "receipt": terminal.model_dump_json()},
        )
        persisted = _load(connection, operation.operation_id, operation.request_binding)
        if persisted is None or persisted.terminal != terminal:
            raise ServiceFault("journal_capture_pending")


def require_retention_operation(connection: Connection, settings: ServiceSettings) -> None:
    """Reject legacy caller-owned period changes after protected floor enrollment.

    The outer operator adapter owns its complete SQL transaction and exact typed
    relay. There is no caller-supplied bypass flag; the database trigger enforces
    the same requirement for direct UPDATE callers.
    """
    enrolled = connection.execute(
        text("SELECT 1 FROM control.recovery_retention_floor_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if enrolled is not None:
        _, current = _current(connection)
        if current != _Periods.desired(settings):
            raise ServiceFault("journal_profile_required")


def _capacity_denial(engine: Engine, settings: ServiceSettings, profile: _Profile) -> None:
    """Apply only restrictions through a preallocated gap when no new relay can fit."""
    with engine.begin() as connection:
        _source(connection, settings, profile)
        _, current = _current(connection)
        desired = _Periods.desired(settings)
        target = _restrictive_periods(current, desired)
        connection.execute(
            text("UPDATE control.recovery_file_floor_health SET capture_gap=true WHERE singleton")
        )
        connection.execute(
            text(
                "UPDATE control.retention_policy SET input_seconds=:input_seconds,"
                "result_seconds=:result_seconds,knowledge_seconds=:knowledge_seconds,"
                "history_seconds=:history_seconds,configuration_seconds=:configuration_seconds "
                "WHERE singleton"
            ),
            target.model_dump(),
        )


def reconfigure_retention(
    engine: Engine,
    settings: ServiceSettings,
    *,
    operation_id: UUID,
    journal_profile: Path,
) -> dict[str, Any]:
    """Apply one stable operator request and acknowledge only independently published floors.

    Increases do not emit a floor or extend stored existing bounds. An operation
    with a local capture gap always reports failure, including on later retries.
    It must be reconciled independently before affected recovery authority can be
    considered; no timeout or successful later operation erases that gap.
    """
    if not isinstance(operation_id, UUID) or operation_id.version != 4:
        raise ServiceFault("invalid_request", 400)
    try:
        desired = _Periods.desired(settings)
        profile = _profile(journal_profile)
        binding = _binding(settings, operation_id, desired)
        with engine.begin() as connection:
            _source(connection, settings, profile)
            if connection.execute(
                text("SELECT capture_gap FROM control.recovery_file_floor_health WHERE singleton")
            ).scalar_one():
                raise ServiceFault("journal_capture_gap")
            operation = _propose(connection, settings, profile, operation_id, binding, desired)
        if operation.local_gap:
            raise ServiceFault("journal_capture_gap")
        if operation.capsule is None:
            _apply(engine, settings, profile, operation, intent=None, gap=False)
        else:
            with JournalClient(profile.path) as client:
                if operation.applied_revision is None:
                    request = RetentionFloorIntentRequest(
                        transactionId=str(operation.transaction_id),
                        requestBindingSha256=operation.request_binding,
                        capsule=operation.capsule,
                    )
                    try:
                        intent = client.reserve_retention_floor(request)
                    except ServiceFault as error:
                        if error.code in {"journal_unavailable", "journal_capacity_exceeded"}:
                            _apply(engine, settings, profile, operation, intent=None, gap=True)
                            raise ServiceFault("journal_capture_gap") from None
                        raise
                    operation = _apply(
                        engine,
                        settings,
                        profile,
                        operation,
                        intent=intent,
                        gap=False,
                    )
                _publish(engine, settings, profile, client, operation)
        return {"operationId": str(operation_id), "publicationState": "published"}
    except ServiceFault as error:
        if error.code in {"rate_limited", "journal_capacity_exceeded", "journal_capture_gap"}:
            _capacity_denial(engine, settings, _profile(journal_profile))
            raise ServiceFault("journal_capture_gap") from None
        raise
    except SQLAlchemyError:
        raise ServiceFault("operator_retention_failed") from None
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("invalid_request", 400) from None
