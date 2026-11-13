"""Capture coordinator fencing without treating custody as complete recovery coverage.

Every journal call happens outside a SQL transaction. A committed source outbox
can replay its exact terminal capsule; it cannot replay the business mutation or
turn an orphan independent intent into evidence of rollback.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from uuid import UUID, uuid4

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text

from mycelial.services.database import require_schema
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    EntityRef,
    FenceCapsule,
    IntentRequest,
    JournalClient,
    protected_json,
)
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore, charge

MAX_OUTBOX = 1024
ENROLLMENT_CONTROL_BYTES = 4096


def _profile(settings: ServiceSettings) -> tuple[ClientProfile, str]:
    path = settings.recovery_journal_profile
    if path is None:
        raise ServiceFault("journal_profile_required")
    try:
        profile = ClientProfile.model_validate(protected_json(Path(path), 65536))
    except ValueError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    if (profile.authorityRef.kind, profile.authorityRef.id) != (
        settings.kind,
        settings.instance_id,
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    return profile, hashlib.sha256(rfc8785.dumps(profile.model_dump())).hexdigest()


def _enrollment(connection: Connection, settings: ServiceSettings) -> str | None:
    """Bind even unenrolled guards to actual SQL identity, never settings alone."""
    actual = connection.execute(
        text(
            "SELECT kind,instance_id::text,owner_id::text,network_id::text "
            "FROM control.instance WHERE singleton"
        )
    ).one()
    if tuple(actual) != (
        settings.kind,
        settings.instance_id,
        settings.owner_id,
        settings.network_id,
    ):
        raise ServiceFault("journal_identity_mismatch", 403)
    # Validate a supplied profile before either enrollment or legacy fresh use.
    # An omitted profile is permitted only while no permanent pin exists.
    supplied = _profile(settings)[1] if settings.recovery_journal_profile is not None else None
    recorded = connection.execute(
        text("SELECT profile_sha256 FROM control.recovery_capture_enrollment WHERE singleton")
    ).scalar_one_or_none()
    if recorded is not None:
        if supplied is None:
            raise ServiceFault("journal_profile_required")
        if recorded != supplied:
            raise ServiceFault("journal_identity_mismatch", 403)
    return recorded


def require_capture_barrier(
    connection: Connection, settings: ServiceSettings, generation: int | None = None
) -> None:
    """Deny removed profiles and unpublished captured generations before fresh use."""
    enrolled = _enrollment(connection, settings)
    if enrolled is None:
        if settings.recovery_journal_profile is not None and generation is not None:
            raise ServiceFault("journal_capture_pending")
        return
    pending = connection.execute(
        text("SELECT 1 FROM control.recovery_journal_outbox WHERE terminal_receipt IS NULL LIMIT 1")
    ).scalar_one_or_none()
    if pending is not None:
        raise ServiceFault("journal_capture_pending")
    if (
        generation is not None
        and connection.execute(
            text(
                "SELECT 1 FROM control.recovery_journal_outbox "
                "WHERE after_generation=:generation AND terminal_receipt IS NOT NULL"
            ),
            {"generation": generation},
        ).scalar_one_or_none()
        is None
    ):
        raise ServiceFault("journal_capture_pending")


def _publish(store: ControlStore, client: JournalClient) -> None:
    """Retry at most one already committed transition; custody owns idempotence."""
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        _enrollment(connection, store.settings)
        row = (
            connection.execute(
                text(
                    "SELECT transaction_id,intent_receipt,capsule "
                    "FROM control.recovery_journal_outbox "
                    "WHERE terminal_receipt IS NULL ORDER BY after_generation LIMIT 1"
                )
            )
            .mappings()
            .one_or_none()
        )
    if row is None:
        return
    try:
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        capsule = FenceCapsule.model_validate(row["capsule"])
    except ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    terminal = client.commit_intent(intent, capsule)
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        _enrollment(connection, store.settings)
        connection.execute(
            text(
                "UPDATE control.recovery_journal_outbox "
                "SET terminal_receipt=CAST(:receipt AS jsonb) "
                "WHERE transaction_id=:id AND terminal_receipt IS NULL"
            ),
            {"id": row["transaction_id"], "receipt": terminal.model_dump_json()},
        )


def acquire_captured(store: ControlStore, holder: UUID) -> int | None:
    """Reserve independently, CAS once, publish, and recheck the actual source lease."""
    profile, profile_digest = _profile(store.settings)
    path = store.settings.recovery_journal_profile
    if path is None:
        raise ServiceFault("journal_profile_required")
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
        enrolled = _enrollment(connection, store.settings)
        if enrolled is None:
            # Persist the omission guard before any custody call. Enrollment is
            # local control state, not a generation grant or capture coverage.
            charge(connection, ENROLLMENT_CONTROL_BYTES, 0)
            connection.execute(
                text(
                    "INSERT INTO control.recovery_capture_enrollment(singleton,profile_sha256,"
                    "authority_id,stream_id,epoch,service_id) "
                    "VALUES(true,:profile,:authority,:stream,:epoch,:service)"
                ),
                {
                    "profile": profile_digest,
                    "authority": UUID(store.settings.instance_id),
                    "stream": UUID(profile.streamId),
                    "epoch": profile.epoch,
                    "service": UUID(profile.serviceId),
                },
            )
        if _enrollment(connection, store.settings) != profile_digest:
            raise ServiceFault("journal_identity_mismatch", 403)
    with JournalClient(Path(path)) as client:
        _publish(store, client)
        with store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            require_capture_barrier(connection, store.settings)
            before = connection.execute(
                text(
                    "SELECT generation FROM control.coordinator WHERE singleton "
                    "AND expires_at<=clock_timestamp()"
                )
            ).scalar_one_or_none()
        if before is None:
            return None
        if type(before) is not int or not 0 <= before < 9007199254740991:
            raise ServiceFault("journal_invalid_request", 400)
        capsule = FenceCapsule(
            kind="coordinator_fenced",
            intentHash="0" * 64,
            beforeGeneration=before,
            afterGeneration=before + 1,
            holderId=str(holder),
        )
        request = IntentRequest(
            transactionId=str(uuid4()),
            bindingSha256=capsule.transition_binding(),
            scopes=["fencing"],
            entities=[EntityRef(family="coordinator", id=store.settings.instance_id)],
        )
        intent = client.reserve_intent(request)
        capsule = capsule.model_copy(update={"intentHash": intent.recordHash})
        with store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            require_capture_barrier(connection, store.settings)
            if _enrollment(connection, store.settings) != profile_digest:
                raise ServiceFault("journal_identity_mismatch", 403)
            # Recheck the protected operator profile after independent I/O.
            if _profile(store.settings)[1] != profile_digest:
                raise ServiceFault("journal_identity_mismatch", 403)
            generation = connection.execute(
                text(
                    "UPDATE control.coordinator SET holder=:holder,generation=generation+1,"
                    "expires_at=clock_timestamp()+interval '10 seconds' WHERE singleton "
                    "AND generation=:before AND expires_at<=clock_timestamp() RETURNING generation"
                ),
                {"holder": holder, "before": before},
            ).scalar_one_or_none()
            if generation is None:
                # No abort protocol: the independent intent remains visibly unresolved.
                return None
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            count = connection.execute(
                text("SELECT count(*) FROM control.recovery_journal_outbox")
            ).scalar_one()
            if count >= MAX_OUTBOX:
                raise ServiceFault("journal_capacity_exceeded", 429)
            charge(connection, 8192, 0)
            if _enrollment(connection, store.settings) != profile_digest:
                raise ServiceFault("journal_identity_mismatch", 403)
            connection.execute(
                text(
                    "INSERT INTO control.recovery_journal_outbox(transaction_id,after_generation,"
                    "intent_receipt,capsule) VALUES(:id,:generation,CAST(:intent AS jsonb),"
                    "CAST(:capsule AS jsonb))"
                ),
                {
                    "id": UUID(request.transactionId),
                    "generation": generation,
                    "intent": intent.model_dump_json(),
                    "capsule": capsule.model_dump_json(),
                },
            )
        _publish(store, client)
        with store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            require_capture_barrier(connection, store.settings, generation)
            live = connection.execute(
                text(
                    "SELECT generation FROM control.coordinator WHERE singleton AND holder=:holder "
                    "AND generation=:generation AND expires_at>clock_timestamp()"
                ),
                {"holder": holder, "generation": generation},
            ).scalar_one_or_none()
            if live is None:
                raise ServiceFault("coordinator_fenced")
        return int(generation)
