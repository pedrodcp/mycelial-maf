"""Publish irreversible operator denials through independently retained custody.

This relay belongs to the source operator, not the runtime fencing producer.
Independent I/O never holds a SQL transaction. A committed denial survives a
failed acknowledgement, and retry publishes its exact retained capsule without
repeating or undoing the denial. This slice establishes no baseline coverage.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, Engine, text

from mycelial.services.database import require_schema
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    EntityRef,
    IdentityRevokedCapsule,
    IntentRequest,
    JournalClient,
    protected_json,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge

MAX_REVOCATIONS = 1024
REVOCATION_CONTROL_BYTES = 32768
ENROLLMENT_CONTROL_BYTES = 4096


@dataclass(frozen=True)
class _Profile:
    path: Path
    value: ClientProfile
    sha256: str


@dataclass(frozen=True)
class _Relay:
    transaction_id: UUID
    intent: AppendReceipt
    capsule: IdentityRevokedCapsule
    terminal: AppendReceipt | None


def _profile(path: Path) -> _Profile:
    try:
        value = ClientProfile.model_validate(protected_json(path, 65536))
        return _Profile(path, value, hashlib.sha256(rfc8785.dumps(value.model_dump())).hexdigest())
    except OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _target(capsule: IdentityRevokedCapsule) -> str:
    """Name the composite denial without indexing unrestricted issuer-sized text."""
    return hashlib.sha256(
        b"mycelial-recovery-revocation-target-v1\x00"
        + rfc8785.dumps(
            {
                "issuer": capsule.issuer,
                "kind": capsule.referenceKind,
                "reference": capsule.reference,
            }
        )
    ).hexdigest()


def require_revocation_profile(connection: Connection) -> None:
    """Prevent omission of custody after this source has enrolled operator revocations."""
    if (
        connection.execute(
            text("SELECT 1 FROM control.recovery_revocation_enrollment WHERE singleton")
        ).scalar_one_or_none()
        is not None
    ):
        raise ServiceFault("journal_profile_required")


def _source(
    connection: Connection, profile: _Profile, issuer: str, *, enrolled: bool = False
) -> None:
    """Recheck schema, actual source identity, issuer and immutable local enrollment."""
    require_schema(connection, runtime=False)
    # Runtime credentials cannot enroll operator custody or create denials. Deny
    # them before reading/comparing the operator's immutable profile pin, even
    # when a prior unavailable call has already durably enrolled that operator.
    allowed = connection.execute(
        text(
            "SELECT has_table_privilege(current_user,'control.identity_revocations','INSERT') "
            "AND has_table_privilege(current_user,"
            "'control.recovery_revocation_enrollment','INSERT') "
            "AND has_table_privilege(current_user,"
            "'control.recovery_revocation_outbox','INSERT')"
        )
    ).scalar_one()
    if allowed is not True:
        raise ServiceFault("journal_forbidden", 403)
    connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
    authority = connection.execute(
        text("SELECT kind,instance_id::text FROM control.instance WHERE singleton")
    ).one()
    if (authority[0], authority[1]) != (
        profile.value.authorityRef.kind,
        profile.value.authorityRef.id,
    ) or _profile(profile.path).sha256 != profile.sha256:
        raise ServiceFault("journal_identity_mismatch", 403)
    if (
        connection.execute(
            text("SELECT EXISTS(SELECT 1 FROM control.principals WHERE issuer=:issuer)"),
            {"issuer": issuer},
        ).scalar_one()
        is not True
    ):
        raise ServiceFault("unregistered_revocation_issuer")
    recorded = connection.execute(
        text("SELECT profile_sha256 FROM control.recovery_revocation_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if recorded is not None and recorded != profile.sha256:
        raise ServiceFault("journal_identity_mismatch", 403)
    if enrolled and recorded is None:
        raise ServiceFault("journal_profile_required")


def _relay(connection: Connection, target: str, expected: IdentityRevokedCapsule) -> _Relay | None:
    row = (
        connection.execute(
            text(
                "SELECT transaction_id,intent_receipt,capsule,terminal_receipt "
                "FROM control.recovery_revocation_outbox WHERE target_sha256=:target"
            ),
            {"target": target},
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    try:
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        capsule = IdentityRevokedCapsule.model_validate(row["capsule"])
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None
        )
        if (
            capsule.model_dump(exclude={"intentHash"})
            != expected.model_dump(exclude={"intentHash"})
            or _target(capsule) != target
            or str(row["transaction_id"]) != intent.transactionId
            or capsule.intentHash != intent.recordHash
            or capsule.transition_binding() != intent.bindingSha256
            or intent.phase != "intent"
        ):
            raise ValueError
        return _Relay(row["transaction_id"], intent, capsule, terminal)
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None


def _publish(
    engine: Engine,
    profile: _Profile,
    client: JournalClient,
    target: str,
    relay: _Relay,
) -> None:
    """Acknowledge only this source's exact durable denial and terminal receipt."""
    # The custodian authenticates the current registered producer scope and exact
    # prior receipt, including an idempotent retry of an already published row.
    terminal = client.commit_intent(relay.intent, relay.capsule)
    with engine.begin() as connection:
        _source(connection, profile, relay.capsule.issuer, enrolled=True)
        present = connection.execute(
            text(
                "SELECT 1 FROM control.identity_revocations "
                "WHERE issuer=:issuer AND kind=:kind AND reference=:reference"
            ),
            {
                "issuer": relay.capsule.issuer,
                "kind": relay.capsule.referenceKind,
                "reference": relay.capsule.reference,
            },
        ).scalar_one_or_none()
        if present is None:
            raise ServiceFault("journal_capture_pending")
        connection.execute(
            text(
                "UPDATE control.recovery_revocation_outbox "
                "SET terminal_receipt=CAST(:receipt AS jsonb) "
                "WHERE transaction_id=:id AND terminal_receipt IS NULL"
            ),
            {"id": relay.transaction_id, "receipt": terminal.model_dump_json()},
        )
        persisted = _relay(connection, target, relay.capsule)
        if persisted is None or persisted.terminal != terminal:
            raise ServiceFault("journal_capture_pending")


def revoke_captured(
    engine: Engine,
    issuer: str,
    kind: str,
    reference: str,
    reason: str,
    profile_file: Path,
) -> None:
    """Reserve, commit one monotonic denial, and publish before returning success."""
    profile = _profile(profile_file)
    try:
        capsule = IdentityRevokedCapsule.model_validate(
            {
                "kind": "identity_revoked",
                "intentHash": "0" * 64,
                "issuer": issuer,
                "referenceKind": kind,
                "reference": reference,
            }
        )
    except ValidationError:
        raise ServiceFault("invalid_identity_revocation", 400) from None
    target = _target(capsule)
    with engine.begin() as connection:
        _source(connection, profile, issuer)
        enrolled = connection.execute(
            text("SELECT 1 FROM control.recovery_revocation_enrollment WHERE singleton")
        ).scalar_one_or_none()
        if enrolled is None:
            # Enrollment grants no denial or capture completeness. Persist the
            # profile-omission guard before external I/O so a source crash after
            # independent intent cannot reopen the uncaptured operator path.
            charge(connection, ENROLLMENT_CONTROL_BYTES, 0, safety=True, admission=False)
            connection.execute(
                text(
                    "INSERT INTO control.recovery_revocation_enrollment"
                    "(singleton,profile_sha256,authority_kind,authority_id,"
                    "stream_id,epoch,service_id) "
                    "VALUES(true,:profile,:kind,:authority,:stream,:epoch,:service)"
                ),
                {
                    "profile": profile.sha256,
                    "kind": profile.value.authorityRef.kind,
                    "authority": UUID(profile.value.authorityRef.id),
                    "stream": UUID(profile.value.streamId),
                    "epoch": profile.value.epoch,
                    "service": UUID(profile.value.serviceId),
                },
            )
        _source(connection, profile, issuer, enrolled=True)
        existing = _relay(connection, target, capsule)
    with JournalClient(profile.path) as client:
        if existing is not None:
            _publish(engine, profile, client, target, existing)
            return
        # This denial is irreversible and its exact target is stable. Preserve
        # intent identity even if the source dies before recording its SQL relay.
        # Scope the name to the registered producer/key and custody epoch so it
        # cannot substitute for another producer's reservation.
        request = IntentRequest(
            transactionId=str(
                uuid5(
                    NAMESPACE_URL,
                    rfc8785.dumps(
                        [
                            "mycelial-recovery-revocation-v1",
                            profile.value.authorityRef.model_dump(),
                            profile.value.streamId,
                            profile.value.identity_epoch,
                            profile.value.serviceId,
                            profile.value.keyId,
                            target,
                        ]
                    ).decode("utf-8"),
                )
            ),
            bindingSha256=capsule.transition_binding(),
            scopes=["revocation"],
            entities=[EntityRef(family="identity_revocations", id=profile.value.authorityRef.id)],
        )
        # Current registered scope, UID and producer key are checked here before
        # the covered denial. Enrollment itself grants no revocation authority.
        intent = client.reserve_intent(request)
        capsule = capsule.model_copy(update={"intentHash": intent.recordHash})
        with engine.begin() as connection:
            _source(connection, profile, issuer, enrolled=True)
            committed = _relay(connection, target, capsule)
            if committed is not None and committed.intent != intent:
                raise ServiceFault("journal_identity_mismatch", 403)
            if committed is None:
                count = connection.execute(
                    text("SELECT count(*) FROM control.recovery_revocation_outbox")
                ).scalar_one()
                if count >= MAX_REVOCATIONS:
                    raise ServiceFault("journal_capacity_exceeded", 429)
                # Security denials may use the existing finite safety reserve under
                # ordinary disk pressure. They still cannot exceed logical bounds.
                charge(connection, REVOCATION_CONTROL_BYTES, 0, safety=True, admission=False)
                connection.execute(
                    text(
                        "INSERT INTO control.identity_revocations"
                        "(issuer,kind,reference,reason_code) "
                        "VALUES(:issuer,:kind,:reference,:reason) ON CONFLICT DO NOTHING"
                    ),
                    {"issuer": issuer, "kind": kind, "reference": reference, "reason": reason},
                )
                connection.execute(
                    text(
                        "INSERT INTO control.recovery_revocation_outbox"
                        "(transaction_id,target_sha256,"
                        "intent_receipt,capsule) VALUES(:id,:target,CAST(:intent AS jsonb),"
                        "CAST(:capsule AS jsonb))"
                    ),
                    {
                        "id": UUID(request.transactionId),
                        "target": target,
                        "intent": intent.model_dump_json(),
                        "capsule": capsule.model_dump_json(),
                    },
                )
        _publish(
            engine,
            profile,
            client,
            target,
            committed or _Relay(UUID(request.transactionId), intent, capsule, None),
        )
