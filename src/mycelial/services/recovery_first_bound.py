"""Capture the finite retention catalogue without storing private values in custody.

Preparation persists one first clock before independent intent reservation. Owning
adapters complete the same plan in their body transaction. Publication runs after
SQL commits. Receipt guards add no source, disclosure, or restored-work authority.
"""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid5

import rfc8785
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.database import RuntimePool, require_schema
from mycelial.services.goals import timestamp
from mycelial.services.recovery_journal import (
    RETENTION_RECORD_ROLES,
    AppendReceipt,
    ClientProfile,
    EntityRef,
    FirstRetentionBoundCapsule,
    FirstRetentionBoundIntent,
    FirstRetentionBoundPlan,
    JournalClient,
    RetentionRecordKind,
    RetentionRecordRef,
    RetentionRole,
    first_retention_transaction_id,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota,
    quota_change_id,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, charge_publisher

if TYPE_CHECKING:
    from mycelial.services.store import ControlStore

MAX_RECORDS = 4096
RECORD_BYTES = 32768  # Includes two removal/publication proofs and local progress.
FAMILY_BYTES = 4096  # Includes a permanent preallocated capture-gap marker.


def digest(value: Any) -> str:
    """Hash canonical internal metadata without publishing its private values."""
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def record_id(kind: RetentionRecordKind, authority: str, key: Any) -> UUID:
    """Keep one local identity for a fixed catalogue key, independent of content bytes."""
    return UUID(
        bytes=hashlib.sha256(rfc8785.dumps([kind, authority, key])).digest()[:16], version=4
    )


def first_bound_quota_owner(kind: RetentionRecordKind, identifier: UUID) -> UUID:
    """Give each record its own storage charge, also when two kinds share one UUID.

    A task's input and result use the task ID, and a broker action and its result
    use the action ID. One owner for both would make custody refuse the second charge.
    """
    return uuid5(identifier, f"first-retention-bound:{kind}")


def receipt_trust(profile: ClientProfile) -> str:
    """Separate public receipt trust from the independently registered producer key."""
    return digest(
        [
            profile.authorityRef.model_dump(),
            profile.streamId,
            profile.epoch,
            [key.model_dump() for key in profile.recordKeys],
        ]
    )


def _profile(path: Path | None, connection: Connection) -> ClientProfile:
    if path is None:
        raise ServiceFault("journal_profile_required")
    try:
        profile = ClientProfile.model_validate(protected_json(path, 65536))
        actual = connection.execute(
            text("SELECT kind,instance_id::text FROM control.instance WHERE singleton")
        ).one()
        if (profile.authorityRef.kind, profile.authorityRef.id) != tuple(actual):
            raise ServiceFault("journal_identity_mismatch", 403)
        return profile
    except OSError, ValueError, TypeError:
        raise ServiceFault("journal_invalid_request", 400) from None


@dataclass(frozen=True)
class BoundRecord:
    """Expose only a validated first proposal and its authenticated local progress."""

    plan: FirstRetentionBoundPlan
    profile_sha256: str
    intent: AppendReceipt | None
    completion: FirstRetentionBoundCapsule | None
    terminal: AppendReceipt | None


def _record(
    connection: Connection, kind: RetentionRecordKind, identifier: UUID
) -> BoundRecord | None:
    row = (
        connection.execute(
            text(
                "SELECT profile_sha256,bound_plan,intent_receipt,completion,terminal_receipt "
                "FROM control.recovery_retention_records WHERE record_kind=:kind AND record_id=:id"
            ),
            {"kind": kind, "id": identifier},
        )
        .mappings()
        .one_or_none()
    )
    return decode_bound_record(dict(row) if row is not None else None, kind, identifier)


def decode_bound_record(
    row: Mapping[str, Any] | None,
    kind: RetentionRecordKind,
    identifier: UUID,
) -> BoundRecord | None:
    """Validate closed source progress from runtime SQL or a narrow safe exporter view."""
    if row is None:
        return None
    try:
        plan = FirstRetentionBoundPlan.model_validate(row["bound_plan"])
        intent = (
            AppendReceipt.model_validate(row["intent_receipt"]) if row["intent_receipt"] else None
        )
        completion = (
            FirstRetentionBoundCapsule.model_validate(row["completion"])
            if row["completion"]
            else None
        )
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"]
            else None
        )
        if plan.recordRef.recordKind != kind or plan.recordRef.recordId != str(identifier):
            raise ValueError
        if intent is not None and (
            intent.phase != "intent"
            or intent.bindingSha256 != plan.transition_binding()
            or intent.transactionId
            != first_retention_transaction_id(intent.authorityRef, plan.recordRef)
        ):
            raise ValueError
        if completion is not None and (
            intent is None
            or completion.boundPlan != plan
            or completion.intentHash != intent.recordHash
        ):
            raise ValueError
        if terminal is not None and (
            intent is None
            or completion is None
            or terminal.phase != "commit"
            or terminal.transactionId != intent.transactionId
            or terminal.bindingSha256 != intent.bindingSha256
            or terminal.authorityRef != intent.authorityRef
            or terminal.streamId != intent.streamId
            or terminal.epoch < intent.epoch
            or terminal.sequence <= intent.sequence
        ):
            raise ValueError
        return BoundRecord(plan, row["profile_sha256"], intent, completion, terminal)
    except ValueError, TypeError:
        raise ServiceFault("journal_capture_pending") from None


def runtime_enrolled(connection: Connection, *, network: bool) -> bool:
    """Detect retained runtime enrollment before an omitted profile can admit private bytes."""
    enrolled = bool(
        connection.execute(
            text(
                "SELECT EXISTS(SELECT 1 FROM control.recovery_collection_enrollment) "
                "OR EXISTS(SELECT 1 FROM control.recovery_file_collection_enrollment) "
                "OR EXISTS(SELECT 1 FROM control.recovery_retention_enrollment) "
                "OR EXISTS(SELECT 1 FROM control.recovery_work_enrollment) "
                "OR EXISTS(SELECT 1 FROM control.recovery_accounting_enrollment) "
                "OR EXISTS(SELECT 1 FROM control.recovery_action_enrollment) "
                "OR EXISTS(SELECT 1 FROM control.recovery_capture_enrollment) "
                "OR EXISTS(SELECT 1 FROM control.recovery_revocation_enrollment) "
                "OR EXISTS(SELECT 1 FROM control.recovery_deletion_enrollment)"
            )
        ).scalar_one()
    )
    if not enrolled and network:
        enrolled = bool(
            connection.execute(
                text("SELECT EXISTS(SELECT 1 FROM control.recovery_membership_enrollment)")
            ).scalar_one()
        )
    return enrolled


def require_first_bound(
    store: ControlStore,
    connection: Connection,
    kind: RetentionRecordKind,
    identifier: UUID,
    *,
    content: bytes | None = None,
) -> BoundRecord | None:
    """Guard dependent use with current protected public trust and exact signed publication."""
    enrolled = (
        connection.execute(
            text(
                "SELECT trust_sha256,capture_gap FROM control.recovery_retention_enrollment "
                "WHERE record_kind=:kind"
            ),
            {"kind": kind},
        )
        .mappings()
        .one_or_none()
    )
    record = _record(connection, kind, identifier)
    if enrolled is None and record is None:
        return None  # No retrospective claim for legacy records.
    path = (
        Path(store.settings.recovery_journal_profile)
        if store.settings.recovery_journal_profile
        else None
    )
    profile = _profile(path, connection)
    if enrolled is None or enrolled["trust_sha256"] != receipt_trust(profile):
        raise ServiceFault("journal_identity_mismatch", 403)
    if enrolled["capture_gap"]:
        raise ServiceFault("journal_capture_pending")
    if record is None:
        return None
    if record.intent is None or record.completion is None or record.terminal is None:
        raise ServiceFault("journal_capture_pending")
    verify_append_receipt(profile, record.intent)
    verify_append_receipt(profile, record.terminal)
    removal = connection.execute(
        text(
            "SELECT removal_intent_receipt FROM "
            "control.recovery_retention_records WHERE record_kind=:kind AND record_id=:id"
        ),
        {"kind": kind, "id": identifier},
    ).scalar_one()
    if removal is not None:
        from mycelial.services.recovery_record_removal import verify_removal_intent

        verify_removal_intent(profile, record, AppendReceipt.model_validate(removal))
    if content is not None and (
        len(content) != record.completion.sizeBytes
        or hashlib.sha256(content).hexdigest() != record.completion.contentSha256
    ):
        raise ServiceFault("journal_capture_pending")
    return record


class FirstBoundCapture:
    """Own bounded first proposals for explicit source adapters and fixed record kinds."""

    def __init__(self, store: ControlStore) -> None:
        """Use the installed runtime producer and its explicit local retention periods."""
        self.store: ControlStore | None = store
        self.engine: Engine | RuntimePool = store.pools.ordinary
        self.path = (
            Path(store.settings.recovery_journal_profile)
            if store.settings.recovery_journal_profile
            else None
        )
        self.periods: Mapping[RetentionRole, int | None] = {
            "input": store.settings.input_retention_seconds,
            "result": store.settings.result_retention_seconds,
            "knowledge": store.settings.knowledge_retention_seconds,
            "history": store.settings.history_retention_seconds,
            "configuration": store.settings.configuration_retention_seconds,
        }
        self.operator = False
        self.network = store.settings.kind == "network"

    @classmethod
    def for_operator(cls, engine: Engine, profile: Path | None) -> FirstBoundCapture:
        """Use an explicit protected operator producer, without runtime key impersonation."""
        source = cls.__new__(cls)
        source.store = None
        source.engine, source.path = engine, profile
        source.periods = {role: None for role in RETENTION_RECORD_ROLES.values()}
        source.operator = True
        source.network = False
        return source

    def _client(self) -> JournalClient:
        """Require a protected producer profile before opening a custody connection."""
        if self.path is None:
            raise ServiceFault("journal_profile_required")
        return JournalClient(self.path)

    def _enrollment(
        self,
        connection: Connection,
        kind: RetentionRecordKind,
        profile: ClientProfile,
    ) -> None:
        profile_hash = digest(profile.model_dump())
        if self.operator:
            # As with retention floors, privileged SQL does not turn an
            # enrolled runtime credential into a separate operator producer.
            runtime_sources = connection.execute(
                text(
                    "SELECT profile_sha256,service_id::text AS service_id,NULL::text AS key_id "
                    "FROM control.recovery_collection_enrollment UNION ALL "
                    "SELECT profile_sha256,service_id::text,NULL::text "
                    "FROM control.recovery_file_collection_enrollment UNION ALL "
                    "SELECT profile_sha256,service_id::text,NULL::text "
                    "FROM control.recovery_capture_enrollment UNION ALL "
                    "SELECT profile_sha256,service_id::text,NULL::text "
                    "FROM control.recovery_revocation_enrollment UNION ALL "
                    "SELECT profile_sha256,service_id::text,NULL::text "
                    "FROM control.recovery_accounting_enrollment UNION ALL "
                    "SELECT profile_sha256,NULL::text,NULL::text "
                    "FROM control.recovery_work_enrollment UNION ALL "
                    "SELECT profile_sha256,NULL::text,NULL::text "
                    "FROM control.recovery_action_enrollment UNION ALL "
                    "SELECT profile_sha256,NULL::text,NULL::text "
                    "FROM control.recovery_deletion_enrollment UNION ALL "
                    "SELECT profile_sha256,producer_service_id::text,producer_key_id "
                    "FROM control.recovery_retention_enrollment "
                    "WHERE record_kind<>'event_configuration'"
                )
            ).all()
            if any(
                row[0] == profile_hash or row[1] == profile.serviceId or row[2] == profile.keyId
                for row in runtime_sources
            ):
                raise ServiceFault("journal_identity_mismatch", 403)
        row = (
            connection.execute(
                text("SELECT * FROM control.recovery_retention_enrollment WHERE record_kind=:kind"),
                {"kind": kind},
            )
            .mappings()
            .one_or_none()
        )
        if row is None:
            charge(connection, FAMILY_BYTES, 0)
            connection.execute(
                text(
                    "INSERT INTO control.recovery_retention_enrollment "
                    "(record_kind,profile_sha256,trust_sha256,producer_service_id,producer_key_id) "
                    "VALUES(:kind,:profile,:trust,:service,:key)"
                ),
                {
                    "kind": kind,
                    "profile": profile_hash,
                    "trust": receipt_trust(profile),
                    "service": UUID(profile.serviceId),
                    "key": profile.keyId,
                },
            )
        elif (
            row["profile_sha256"] != profile_hash
            or row["trust_sha256"] != receipt_trust(profile)
            or str(row["producer_service_id"]) != profile.serviceId
            or row["producer_key_id"] != profile.keyId
        ):
            raise ServiceFault("journal_identity_mismatch", 403)
        elif row["capture_gap"]:
            raise ServiceFault("journal_capture_pending")

    def prepare(
        self,
        kind: RetentionRecordKind,
        identifier: UUID,
        key: Any,
        request_binding: str,
        maximum_bytes: int,
        *,
        guard: Callable[[Connection], bool],
        source_bindings: Any = None,
        source_bounds: Sequence[datetime] = (),
        publish_existing: bool = True,
        publisher: UUID | None = None,
        first_collected_at: datetime | None = None,
    ) -> BoundRecord | None:
        """Authorize and reserve before SQL; the guard reports an existing legacy body."""
        if self.operator and kind != "event_configuration":
            raise ServiceFault("journal_forbidden", 403)
        quota_owner = first_bound_quota_owner(kind, identifier)
        try:
            with self.engine.begin() as connection:
                require_schema(connection, runtime=not self.operator)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                legacy = guard(connection)
                if connection.execute(
                    text("SELECT capture_gap FROM control.retention_health WHERE singleton")
                ).scalar_one():
                    raise ServiceFault("journal_capture_pending")
                existing = _record(connection, kind, identifier)
                enrolled = connection.execute(
                    text(
                        "SELECT 1 FROM control.recovery_retention_enrollment WHERE "
                        "record_kind=:kind"
                    ),
                    {"kind": kind},
                ).scalar_one_or_none()
                if self.path is None and enrolled is None and existing is None:
                    # A removed profile cannot switch a source enrolled through
                    # another runtime family back to uncaptured admission.
                    previously_enrolled = runtime_enrolled(connection, network=self.network)
                    if not previously_enrolled:
                        return None
                profile = _profile(self.path, connection)
                bind_quota_owner(connection, quota_owner, request_binding)
                self._enrollment(connection, kind, profile)
                if existing is None and legacy:
                    return None
                if existing is None:
                    policy = (
                        connection.execute(
                            text("SELECT * FROM control.retention_policy WHERE singleton")
                        )
                        .mappings()
                        .one()
                    )
                    role = RETENTION_RECORD_ROLES[kind]
                    operator_seconds = policy[role + "_seconds"]
                    local_seconds = self.periods[role]
                    if operator_seconds is None or (local_seconds is None and not self.operator):
                        raise ServiceFault("configuration_retention_unconfigured", 503)
                    seconds = min(int(operator_seconds), local_seconds or int(operator_seconds))
                    now = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
                    collected = first_collected_at or now
                    if collected.tzinfo is None or collected > now:
                        raise ServiceFault("invalid_request", 400)
                    until = (
                        min(collected + timedelta(seconds=seconds), *source_bounds)
                        if source_bounds
                        else collected + timedelta(seconds=seconds)
                    )
                    if until <= collected:
                        raise ServiceFault("content_expired", 410)
                    plan = FirstRetentionBoundPlan(
                        recordRef=RetentionRecordRef(
                            recordKind=kind, recordId=str(identifier), recordKeySha256=digest(key)
                        ),
                        contentRole=role,
                        requestBindingSha256=request_binding,
                        collectedAt=timestamp(collected),
                        originalDeleteBy=timestamp(until),
                        effectiveDeleteBy=timestamp(until),
                        maximumBytes=maximum_bytes,
                        retentionPolicyRevision=policy["revision"],
                        sourceBindingsSha256=digest(source_bindings),
                        sourceDeleteBy=[timestamp(value) for value in source_bounds],
                    )
                    count = connection.execute(
                        text(
                            "SELECT count(*) FROM control.recovery_retention_records WHERE "
                            "record_kind=:kind"
                        ),
                        {"kind": kind},
                    ).scalar_one()
                    if count >= MAX_RECORDS:
                        raise ServiceFault("journal_capacity_exceeded", 429)
                    charge(connection, RECORD_BYTES, 0)
                    if publisher is not None:
                        charge_publisher(connection, publisher, RECORD_BYTES, 0)
                    connection.execute(
                        text(
                            "INSERT INTO control.recovery_retention_records "
                            "(record_kind,record_id,record_key_sha256,profile_sha256,bound_plan) "
                            "VALUES(:kind,:id,:key,:profile,CAST(:plan AS jsonb))"
                        ),
                        {
                            "kind": kind,
                            "id": identifier,
                            "key": digest(key),
                            "profile": digest(profile.model_dump()),
                            "plan": plan.model_dump_json(),
                        },
                    )
                    existing = _record(connection, kind, identifier)
                if existing is None or (
                    existing.plan.requestBindingSha256 != request_binding
                    or existing.plan.recordRef.recordKeySha256 != digest(key)
                    or existing.profile_sha256 != digest(profile.model_dump())
                    or (
                        first_collected_at is not None
                        and datetime.fromisoformat(existing.plan.collectedAt) != first_collected_at
                    )
                ):
                    raise ServiceFault("conflict", 409)
            if existing.intent is None and self.store is not None:
                publish_storage_quota(self.store, quota_owner)
                if publisher is not None:
                    instance = UUID(self.store.settings.instance_id)
                    self.store.accounting.publish(
                        quota_change_id(quota_owner, instance, "publisher", publisher)
                    )
            if existing.intent is None:
                with self._client() as client:
                    intent = client.reserve_first_bound(
                        FirstRetentionBoundIntent(
                            transactionId=first_retention_transaction_id(
                                profile.authorityRef, existing.plan.recordRef
                            ),
                            bindingSha256=existing.plan.transition_binding(),
                            scopes=["deletion"],
                            entities=[EntityRef(family="retention_records", id=str(identifier))],
                            boundPlan=existing.plan,
                        )
                    )
                with self.engine.begin() as connection:
                    connection.execute(
                        text("SELECT singleton FROM control.storage_usage FOR UPDATE")
                    )
                    guard(connection)
                    self._enrollment(connection, kind, _profile(self.path, connection))
                    connection.execute(
                        text(
                            "UPDATE control.recovery_retention_records SET "
                            "intent_receipt=CAST(:intent AS jsonb) "
                            "WHERE record_kind=:kind AND record_id=:id AND intent_receipt IS NULL"
                        ),
                        {"intent": intent.model_dump_json(), "kind": kind, "id": identifier},
                    )
                    existing = _record(connection, kind, identifier)
            if existing is None:
                raise ServiceFault("journal_capture_pending")
            if existing.completion is not None and publish_existing:
                self.publish(kind, identifier)
                with self.engine.begin() as connection:
                    existing = _record(connection, kind, identifier)
            if existing is not None:
                from mycelial.services.recovery_record_removal import prepare_record_removal

                prepare_record_removal(self, existing, key, guard)
            return existing
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def complete(
        self,
        connection: Connection,
        record: BoundRecord,
        content: bytes,
        metadata: Any,
        *,
        until: datetime | None = None,
    ) -> datetime:
        """Commit actual body digests with the first clock in its owning transaction."""
        kind, identifier = record.plan.recordRef.recordKind, UUID(record.plan.recordRef.recordId)
        current = _record(connection, kind, identifier)
        if current is None or current.plan != record.plan or current.intent is None:
            raise ServiceFault("journal_capture_pending")
        profile = _profile(self.path, connection)
        self._enrollment(connection, kind, profile)
        verify_append_receipt(profile, current.intent)
        if current.completion is not None:
            if current.completion.contentSha256 != hashlib.sha256(content).hexdigest():
                raise ServiceFault("conflict", 409)
            return datetime.fromisoformat(current.completion.effectiveDeleteBy)
        role = record.plan.contentRole
        seconds = connection.execute(
            text(
                "SELECT CASE :role WHEN 'input' THEN input_seconds WHEN 'result' THEN "
                "result_seconds "
                "WHEN 'knowledge' THEN knowledge_seconds WHEN 'history' THEN history_seconds "
                "ELSE configuration_seconds END FROM control.retention_policy WHERE singleton"
            ),
            {"role": role},
        ).scalar_one()
        if seconds is None:
            raise ServiceFault("configuration_retention_unconfigured", 503)
        expires = min(
            datetime.fromisoformat(record.plan.effectiveDeleteBy),
            datetime.fromisoformat(record.plan.collectedAt)
            + timedelta(seconds=min(int(seconds), self.periods[role] or int(seconds))),
        )
        if until is not None:
            expires = min(expires, until)
        now = connection.execute(text("SELECT clock_timestamp()")).scalar_one()
        if now >= expires:
            raise ServiceFault("content_expired", 410)
        completion = FirstRetentionBoundCapsule(
            kind="first_retention_bound",
            intentHash=current.intent.recordHash,
            boundPlan=current.plan,
            contentSha256=hashlib.sha256(content).hexdigest(),
            metadataSha256=digest(metadata),
            sizeBytes=len(content),
            boundAt=timestamp(now),
            effectiveDeleteBy=timestamp(expires),
        )
        connection.execute(
            text(
                "UPDATE control.recovery_retention_records SET completion=CAST(:completion "
                "AS jsonb),"
                "completion_xid=pg_current_xact_id()::text WHERE record_kind=:kind AND "
                "record_id=:id"
            ),
            {"completion": completion.model_dump_json(), "kind": kind, "id": identifier},
        )
        return expires

    def publish(self, kind: RetentionRecordKind, identifier: UUID) -> None:
        """Translate source-storage faults after an actual owning completion commits."""
        try:
            self._publish(kind, identifier)
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None

    def _publish(self, kind: RetentionRecordKind, identifier: UUID) -> None:
        """Publish an actual retained completion without selecting private source bodies."""
        with self.engine.begin() as connection:
            record = _record(connection, kind, identifier)
            if record is None or record.completion is None:
                return
            profile = _profile(self.path, connection)
            self._enrollment(connection, kind, profile)
            if record.intent is None:
                raise ServiceFault("journal_capture_pending")
            verify_append_receipt(profile, record.intent)
            if record.terminal is not None:
                verify_append_receipt(profile, record.terminal)
                return
        with self._client() as client:
            terminal = client.commit_intent(record.intent, record.completion)
        with self.engine.begin() as connection:
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            self._enrollment(connection, kind, _profile(self.path, connection))
            connection.execute(
                text(
                    "UPDATE control.recovery_retention_records SET "
                    "terminal_receipt=CAST(:terminal AS jsonb) "
                    "WHERE record_kind=:kind AND record_id=:id AND terminal_receipt IS NULL"
                ),
                {"terminal": terminal.model_dump_json(), "kind": kind, "id": identifier},
            )
            actual = _record(connection, kind, identifier)
            if actual is None or actual.terminal != terminal:
                raise ServiceFault("journal_capture_pending")


def first_bounds_pending(store: ControlStore) -> bool:
    """Report incomplete admission or a permanent safety gap without contacting custody."""
    with store.pools.control.begin() as connection:
        return bool(
            connection.execute(
                text(
                    "SELECT EXISTS(SELECT 1 FROM control.recovery_retention_enrollment "
                    "WHERE capture_gap) "
                    "OR EXISTS(SELECT 1 FROM control.retention_health WHERE capture_gap) "
                    "OR EXISTS(SELECT 1 FROM control.recovery_retention_records WHERE "
                    "terminal_receipt IS NULL)"
                )
            ).scalar_one()
        )


def publish_first_bounds(store: ControlStore) -> None:
    """Retry runtime-owned completions; operator producers keep their separate key boundary."""
    capture = FirstBoundCapture(store)
    with store.pools.control.begin() as connection:
        if capture.path is None:
            if connection.execute(
                text("SELECT 1 FROM control.recovery_retention_enrollment LIMIT 1")
            ).scalar_one_or_none():
                raise ServiceFault("journal_profile_required")
            return
        profile = _profile(capture.path, connection)
        rows = connection.execute(
            text(
                "SELECT r.record_kind,r.record_id FROM control.recovery_retention_records r JOIN "
                "control.recovery_retention_enrollment e USING(record_kind) WHERE "
                "r.completion IS NOT NULL "
                "AND r.terminal_receipt IS NULL AND r.record_kind<>'event_configuration' "
                "AND e.producer_service_id=:service AND "
                "e.producer_key_id=:key "
                "ORDER BY r.record_kind,r.record_id LIMIT 64"
            ),
            {"service": UUID(profile.serviceId), "key": profile.keyId},
        ).all()
    for kind, identifier in rows:
        capture.publish(kind, identifier)
