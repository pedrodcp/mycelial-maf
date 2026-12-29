"""Capture coordinator fencing without treating custody as complete recovery coverage.

Every journal call happens outside a SQL transaction. A committed source outbox
can replay its exact terminal capsule; it cannot replay the business mutation or
turn an orphan independent intent into evidence of rollback.
"""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.engine import RowMapping

from mycelial.services.database import require_schema
from mycelial.services.recovery_journal import (
    MAX_SAFE,
    AppendReceipt,
    ClientProfile,
    EntityRef,
    FenceCapsule,
    IntentRequest,
    JournalClient,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.recovery_quota_accounting import bind_quota_owner, publish_storage_quota
from mycelial.services.recovery_relay_reclaim import RelayCandidate, RelayKind, RelayPage
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore, charge

MAX_OUTBOX = 1024
RELAY_BYTES = 8192
# Each reclaim makes a concurrent request try again for a moment, so wait for a
# full batch: at most 256 KiB is held.
MIN_RECLAIM_RELAYS = 32
ENROLLMENT_CONTROL_BYTES = 4096
LEASE_SECONDS = 10


@dataclass
class PendingAcquisition:
    """Keep the process deadline for the same intended generation across retries."""

    generation: int | None = None
    started: float = 0.0
    tentative_holder: UUID | None = None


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


def _require_source_identity(connection: Connection, settings: ServiceSettings) -> None:
    """Check the source identity before any coordinator-specific SQL access."""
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


def _enrollment(connection: Connection, settings: ServiceSettings) -> str | None:
    """Bind even unenrolled guards to actual SQL identity, never settings alone."""
    _require_source_identity(connection, settings)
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
    connection: Connection,
    settings: ServiceSettings,
    generation: int | None = None,
    *,
    holder: UUID | None = None,
) -> None:
    """Check retained proof under the caller's applicable source lock without RPCs."""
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
    # A newer genuine receipt cannot hide an older malformed non-NULL marker.
    # Bound both SQL materialization and cryptographic work by the existing
    # finite relay budget; this is local history integrity, not capture coverage.
    rows = (
        connection.execute(
            text(
                "SELECT transaction_id,after_generation,intent_receipt,capsule,terminal_receipt "
                "FROM control.recovery_journal_outbox ORDER BY after_generation LIMIT :limit"
            ),
            {"limit": MAX_OUTBOX + 1},
        )
        .mappings()
        .all()
    )
    if len(rows) > MAX_OUTBOX:
        raise ServiceFault("journal_capacity_exceeded", 429)
    profile = _profile(settings)[0]
    found = generation is None
    for row in rows:
        _, capsule = _validated_relay(profile, row, require_terminal=True)
        if row["after_generation"] == generation:
            found = holder is not None and capsule.holderId == str(holder)
    if not found:
        raise ServiceFault("journal_capture_pending")


def _acquisition_id(profile: ClientProfile, transition_binding: str) -> str:
    """Bind retries to one transition and its exact independently enrolled producer."""
    binding = rfc8785.dumps(
        [
            "mycelial-coordinator-fence-v1",
            profile.authorityRef.model_dump(),
            profile.streamId,
            profile.identity_epoch,
            profile.serviceId,
            profile.keyId,
            transition_binding,
        ]
    )
    return str(uuid5(NAMESPACE_URL, binding.decode()))


def _validated_relay(
    profile: ClientProfile, row: RowMapping, *, require_terminal: bool
) -> tuple[AppendReceipt, FenceCapsule]:
    """Authenticate retained progress before using its immutable generation binding.

    A source SQL marker is not independent evidence. Verify its signatures even
    when no publication RPC is needed, including after the prior lease expires.
    """
    try:
        intent = AppendReceipt.model_validate(row["intent_receipt"])
        capsule = FenceCapsule.model_validate(row["capsule"])
        terminal = (
            AppendReceipt.model_validate(row["terminal_receipt"])
            if row["terminal_receipt"] is not None
            else None
        )
    except ValueError, TypeError, ValidationError:
        raise ServiceFault("journal_invalid_request", 400) from None
    verify_append_receipt(profile, intent)
    if terminal is not None:
        verify_append_receipt(profile, terminal)
    binding = capsule.transition_binding()
    if (
        intent.phase != "intent"
        or intent.transactionId != str(row["transaction_id"])
        or (
            UUID(intent.transactionId).version == 5
            and intent.transactionId != _acquisition_id(profile, binding)
        )
        or capsule.kind != "coordinator_fenced"
        or capsule.afterGeneration != row["after_generation"]
        or capsule.afterGeneration != capsule.beforeGeneration + 1
        or capsule.intentHash != intent.recordHash
        or binding != intent.bindingSha256
        or (require_terminal and terminal is None)
        or (
            terminal is not None
            and (
                terminal.phase != "commit"
                or terminal.transactionId != intent.transactionId
                or terminal.bindingSha256 != intent.bindingSha256
                or terminal.sequence <= intent.sequence
            )
        )
    ):
        raise ServiceFault("journal_capture_pending")
    return intent, capsule


def _publish(store: ControlStore, client: JournalClient) -> None:
    """Retry at most one already committed transition; custody owns idempotence."""
    with store.pools.ordinary.begin() as connection:
        require_schema(connection, runtime=True)
        _enrollment(connection, store.settings)
        row = (
            connection.execute(
                text(
                    "SELECT transaction_id,after_generation,intent_receipt,capsule,"
                    "terminal_receipt "
                    "FROM control.recovery_journal_outbox "
                    "WHERE terminal_receipt IS NULL ORDER BY after_generation LIMIT 1"
                )
            )
            .mappings()
            .one_or_none()
        )
    if row is None:
        return
    intent, capsule = _validated_relay(_profile(store.settings)[0], row, require_terminal=False)
    publish_storage_quota(store, _quota_owner(store.settings, capsule.afterGeneration))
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


def lock_coordinator(connection: Connection, settings: ServiceSettings) -> None:
    """Serialize lease checks and mutations before taking the storage lock."""
    _require_source_identity(connection, settings)
    connection.execute(text("SELECT singleton FROM control.coordinator FOR UPDATE")).scalar_one()


def _quota_owner(settings: ServiceSettings, generation: int) -> UUID:
    return uuid5(UUID(settings.instance_id), f"coordinator:{generation}")


def enroll_coordinator_capture(
    connection: Connection, settings: ServiceSettings
) -> tuple[ClientProfile, str]:
    """Pin the exact source profile without granting an epoch or a lease."""
    require_schema(connection, runtime=True)
    profile, profile_digest = _profile(settings)
    lock_coordinator(connection, settings)
    connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
    enrolled = _enrollment(connection, settings)
    if enrolled is None:
        bind_quota_owner(
            connection,
            uuid5(UUID(settings.instance_id), "coordinator-capture-enrollment"),
            profile_digest,
        )
        charge(connection, ENROLLMENT_CONTROL_BYTES, 0)
        connection.execute(
            text(
                "INSERT INTO control.recovery_capture_enrollment(singleton,profile_sha256,"
                "authority_id,stream_id,epoch,service_id) "
                "VALUES(true,:profile,:authority,:stream,:epoch,:service)"
            ),
            {
                "profile": profile_digest,
                "authority": UUID(settings.instance_id),
                "stream": UUID(profile.streamId),
                "epoch": profile.epoch,
                "service": UUID(profile.serviceId),
            },
        )
    if _enrollment(connection, settings) != profile_digest:
        raise ServiceFault("journal_identity_mismatch", 403)
    return profile, profile_digest


def require_published_lease(
    connection: Connection, settings: ServiceSettings, holder: UUID, generation: int
) -> int:
    """Require a live SQL lease for the exact holder and published generation."""
    require_capture_barrier(connection, settings, generation, holder=holder)
    live = connection.execute(
        text(
            "SELECT generation FROM control.coordinator WHERE singleton AND holder=:holder "
            "AND generation=:generation AND expires_at>clock_timestamp()"
        ),
        {"holder": holder, "generation": generation},
    ).scalar_one_or_none()
    if live is None:
        raise ServiceFault("coordinator_fenced")
    return int(live)


def acquire_captured(
    store: ControlStore, holder: UUID, pending: PendingAcquisition
) -> tuple[int, UUID, float] | None:
    """Reserve independently, commit once, and confirm the same live source lease."""
    started = time.monotonic()
    path = store.settings.recovery_journal_profile
    if path is None:
        raise ServiceFault("journal_profile_required")
    with store.pools.ordinary.begin() as connection:
        profile, profile_digest = enroll_coordinator_capture(connection, store.settings)
    with JournalClient(Path(path)) as client:
        _publish(store, client)
        with store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            lock_coordinator(connection, store.settings)
            holder = pending.tentative_holder or holder
            current = connection.execute(
                text(
                    "SELECT generation,holder,expires_at>clock_timestamp() AS live "
                    "FROM control.coordinator WHERE singleton"
                )
            ).one()
            if (
                current.live
                and current.holder == holder
                and pending.generation == current.generation
            ):
                return (
                    require_published_lease(connection, store.settings, holder, current.generation),
                    holder,
                    pending.started,
                )
            require_capture_barrier(connection, store.settings)
            if current.live:
                return None
            before = current.generation
            if type(before) is not int or not 0 <= before < MAX_SAFE:
                raise ServiceFault("journal_invalid_request", 400)
            # A lost reserve response or rolled-back SQL must use the same window.
            if pending.generation != before + 1:
                pending.generation = before + 1
                pending.started = started
            started = pending.started
            if time.monotonic() >= started + LEASE_SECONDS:
                # No live SQL lease exists. Leave the old intent unresolved and
                # use a new transition identity on the next poll.
                pending.tentative_holder = uuid4()
                pending.generation = None
                pending.started = 0.0
                raise ServiceFault("coordinator_fenced")
        capsule = FenceCapsule(
            kind="coordinator_fenced",
            intentHash="0" * 64,
            beforeGeneration=before,
            afterGeneration=before + 1,
            holderId=str(holder),
        )
        binding = capsule.transition_binding()
        request = IntentRequest(
            transactionId=_acquisition_id(profile, binding),
            bindingSha256=binding,
            scopes=["fencing"],
            entities=[EntityRef(family="coordinator", id=store.settings.instance_id)],
        )
        intent = client.reserve_intent(request)
        capsule = capsule.model_copy(update={"intentHash": intent.recordHash})
        with store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            lock_coordinator(connection, store.settings)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            require_capture_barrier(connection, store.settings)
            if _enrollment(connection, store.settings) != profile_digest:
                raise ServiceFault("journal_identity_mismatch", 403)
            if time.monotonic() >= started + LEASE_SECONDS:
                raise ServiceFault("coordinator_fenced")
            generation = connection.execute(
                text(
                    "UPDATE control.coordinator SET holder=:holder,generation=generation+1,"
                    "expires_at=clock_timestamp()+:seconds*interval '1 second' WHERE singleton "
                    "AND generation=:before AND expires_at<=clock_timestamp() RETURNING generation"
                ),
                {"holder": holder, "before": before, "seconds": LEASE_SECONDS},
            ).scalar_one_or_none()
            if generation is None:
                # No abort protocol: the independent intent remains visibly unresolved.
                return None
            count = connection.execute(
                text("SELECT count(*) FROM control.recovery_journal_outbox")
            ).scalar_one()
            if count >= MAX_OUTBOX:
                raise ServiceFault("journal_capacity_exceeded", 429)
            # A new holder may retry an uncommitted generation after its lease window.
            bind_quota_owner(connection, _quota_owner(store.settings, generation))
            charge(connection, RELAY_BYTES, 0)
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
            if time.monotonic() >= started + LEASE_SECONDS:
                raise ServiceFault("coordinator_fenced")
        _publish(store, client)
        with store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            lock_coordinator(connection, store.settings)
            return (
                require_published_lease(connection, store.settings, holder, int(generation)),
                holder,
                started,
            )


class FencingRelays:
    """Offer old coordinator generations to the reclaimer (ticket 62)."""

    kind: RelayKind = "fencing"

    def __init__(self, store: ControlStore) -> None:
        """Authenticate with the same profile and validator as the live guards."""
        self._store = store

    def page(self, connection: Connection, after: int, limit: int) -> RelayPage:
        """Return published generations below the current one, from the oldest up.

        The latest published generation always stays: each lease check reads it.
        A page below ``MIN_RECLAIM_RELAYS`` waits for more.
        """
        settings = self._store.settings
        if (
            settings.kind != "agent"
            or settings.recovery_journal_profile is None
            or _enrollment(connection, settings) is None
        ):
            return RelayPage(Path(), (), None)
        profile, path = _profile(settings)[0], Path(settings.recovery_journal_profile)
        rows = (
            connection.execute(
                text("""
                    SELECT transaction_id,after_generation,intent_receipt,capsule,terminal_receipt
                    FROM control.recovery_journal_outbox c
                    WHERE c.after_generation>:after AND c.terminal_receipt IS NOT NULL
                        AND EXISTS(SELECT FROM control.recovery_journal_outbox n
                            WHERE n.after_generation>c.after_generation
                                AND n.terminal_receipt IS NOT NULL)
                        AND NOT EXISTS(SELECT FROM control.recovery_journal_outbox p
                            WHERE p.after_generation<c.after_generation
                                AND p.terminal_receipt IS NULL)
                        AND EXISTS(SELECT FROM control.coordinator o
                            WHERE o.generation>c.after_generation)
                    ORDER BY c.after_generation LIMIT :limit
                """),
                {"after": after, "limit": limit},
            )
            .mappings()
            .all()
        )
        if len(rows) < MIN_RECLAIM_RELAYS:
            return RelayPage(path, (), None)
        candidates = []
        for row in rows:
            intent, capsule = _validated_relay(profile, row, require_terminal=True)
            candidates.append(
                RelayCandidate(
                    row["transaction_id"],
                    capsule.afterGeneration,
                    intent.transactionId,
                    AppendReceipt.model_validate(row["terminal_receipt"]),
                    RELAY_BYTES,
                )
            )
        cursor = candidates[-1].ordinal if len(rows) == limit else None
        return RelayPage(path, tuple(candidates), cursor)
