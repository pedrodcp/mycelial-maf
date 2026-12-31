"""Fence bounded local processing and message delivery using PostgreSQL generations.

Handlers are trusted installed code and must do only local SQL in the supplied
transaction. Transport is a compatibility seam: owning features must recheck live
membership, policy and request relationships before entering dispatch. An intent
is marked uncertain before remote I/O; no local transaction spans that I/O.

Ticket 48 (WP2, matrix rows P1, D1-D5 and X3) captures this seam at its owner
(decision 15) with ``DeliveryCapture`` (``store.delivery_changes``):

- P1 ``inbox_processed``: the published V1 (or X1) head of the claimed inbox
  row is required, the intent is reserved under the storage lock before the
  claim, and the relay commits with ``processed`` and the slot release.
- D1 ``intent_enqueued``: reserved by ``prepare_outgoing`` before any owning
  SQL (decision 7), saved by ``enqueue`` in the P1 transaction.
- D2 ``send_claimed``: reserved before the claim update, committed with it,
  and published before ``transport`` is ever called.
- D3 ``send_recorded``: only a validated recipient ``ApiReceipt`` records a
  send; ``statusPath`` is checked and dropped (decision 10). The terminal is
  published before ``dispatch_one`` acknowledges (returns ``True``).
- D4/D5/X3 are guards: a lost reply, a transport fault or an invalid response
  writes nothing, so the intent stays ``uncertain`` with its claim and its
  queue slot. A retry is a new D2 with the next attempt, which requires the
  previous D2 terminal (decision 10). No path refunds a slot.

Decisions 27 to 31 record that P1 lists only the intents its transaction
created, that capsules name the storage change actually reserved, that D1
reservations are held in memory until P1 saves them, that own relays are
published before each claim or send, and that head-of-line blocking is
fail-closed.

**A missing receipt never proves non-delivery.** Records hold typed IDs,
digests, generations, closed states, queue deltas and clocks only; message
bodies, ``statusPath`` and transport errors never enter them.
"""

from __future__ import annotations

import hashlib
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from pydantic import ValidationError
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.authority import LiveAuthority
from mycelial.services.contracts import validate_record
from mycelial.services.database import require_schema
from mycelial.services.delivery import DeliveryStore, reserve_queue
from mycelial.services.history_retention import pin_history, require_history
from mycelial.services.policy import PolicyStore
from mycelial.services.recovery_capture import (
    LEASE_SECONDS,
    PendingAcquisition,
    acquire_captured,
    lock_coordinator,
    require_capture_barrier,
    require_published_lease,
)
from mycelial.services.recovery_delivery_change_types import (
    ClaimFacts,
    DeliveryOperation,
    InboxReceiptState,
    OutboxIntentState,
    ProcessingFacts,
    SendReceiptFacts,
    delivery_change_key,
)
from mycelial.services.recovery_delivery_changes import (
    MAX_PUBLICATION_BATCH,
    PreparedDelivery,
    observe_queue,
)
from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE, bind_quota_owner
from mycelial.services.recovery_records import (
    RecordAdmission,
    complete_record,
    prepare_records,
    publish_records,
    require_record,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, check_disk

# The delivery operations this coordinator owns (P1, D1, D2, D3). Their pending
# relays are published before the next claim or send, never re-executed.
COORDINATOR_OPERATIONS: tuple[DeliveryOperation, ...] = (
    "inbox_processed",
    "intent_enqueued",
    "send_claimed",
    "send_recorded",
)


def _utc(value: datetime) -> str:
    """Render one database or local instant as an explicit UTC delivery clock."""
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def _storage_change(connection: Connection) -> str | None:
    """Name the ticket 44 storage change reserved by this owning transaction, if any.

    Capsules name it as ``quotaChangeId`` (decision 8). ``None`` means the
    transaction charged nothing so far or accounting capture is inactive;
    ``DeliveryCapture.save`` then names the change that the relay's own
    charge creates (decision 40).
    """
    quota = connection.info.get(QUOTA_CAPTURE)
    change = quota.storage_change_id() if quota is not None else None
    return None if change is None else str(change)


@dataclass(frozen=True)
class _Claim:
    """A reserved D2 send claim and the published head it extends."""

    prepared: PreparedDelivery
    before: OutboxIntentState


@dataclass(frozen=True)
class OutgoingDelivery:
    """Bind one immutable message intent to a trusted local accounting principal."""

    intent_id: UUID
    principal_id: UUID
    message: dict[str, Any]


class DeliveryCoordinator:
    """Own at most one ten-second lease and fail closed after loss or replacement."""

    def __init__(
        self,
        delivery: DeliveryStore,
        *,
        authority: LiveAuthority | None = None,
        compatibility_only: bool = False,
        policy: PolicyStore | None = None,
        policy_context: Callable[[Connection, dict[str, Any]], tuple[str, dict[str, Any]]]
        | None = None,
    ) -> None:
        """Give every process start a new identity; never reuse a previous claim."""
        self.delivery = delivery
        self.authority = authority
        self.compatibility_only = compatibility_only
        self.policy, self.policy_context = policy, policy_context
        # Background steps check the lease while another thread acquires a new one.
        self._lease_state = threading.Lock()
        self.holder = uuid4()
        self.generation = 0
        self._valid_until = 0.0
        self._renew_at = 0.0
        self._pending_acquisition = PendingAcquisition()
        # D1 intents reserved by ``prepare_outgoing`` and consumed by ``enqueue``
        # (decision 7). Each is an exact, retry-safe custody reservation.
        self._reserved: dict[UUID, PreparedDelivery] = {}
        # The inbox receipt whose P1 transaction is staging outbox intents.
        self._processing_receipt: UUID | None = None

    def acquire(self) -> bool:
        """Acquire an expired lease or acknowledge this process's pending acquisition."""
        started = time.monotonic()
        holder = self.holder
        try:
            if self.delivery.store.settings.recovery_journal_profile is not None:
                acquired = acquire_captured(self.delivery.store, holder, self._pending_acquisition)
                row = None
                if acquired is not None:
                    row, holder, started = acquired
            else:
                row = self._acquire_uncaptured()
            if row is None:
                self._valid_until = 0
                return False
            if time.monotonic() >= started + LEASE_SECONDS:
                raise ServiceFault("coordinator_fenced")
            with self._lease_state:
                self.holder = holder
                self.generation = row
                self._valid_until = started + LEASE_SECONDS
            self._renew_at = started + 2
            self._pending_acquisition = PendingAcquisition()
            return True
        except ServiceFault:
            self._valid_until = 0
            raise
        except SQLAlchemyError:
            self._valid_until = 0
            raise ServiceFault("storage_unavailable") from None

    def _acquire_uncaptured(self) -> int | None:
        """Keep legacy acquisition only while no capture enrollment exists."""
        with self.delivery.store.pools.ordinary.begin() as connection:
            require_schema(connection, runtime=True)
            lock_coordinator(connection, self.delivery.store.settings)
            connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
            require_capture_barrier(connection, self.delivery.store.settings)
            row = connection.execute(
                text(
                    "UPDATE control.coordinator SET holder=:holder,generation=generation+1,"
                    "expires_at=clock_timestamp()+:seconds*interval '1 second' "
                    "WHERE singleton AND expires_at<=clock_timestamp() RETURNING generation"
                ),
                {"holder": self.holder, "seconds": LEASE_SECONDS},
            ).scalar_one_or_none()
            return int(row) if row is not None else None

    def renew(self) -> None:
        """Renew every two seconds; expiry never resurrects an old generation."""
        started = time.monotonic()
        try:
            with self.delivery.store.pools.ordinary.begin() as connection:
                generation = self.fence(connection)
                renewed = connection.execute(
                    text(
                        "UPDATE control.coordinator SET "
                        "expires_at=clock_timestamp()+:seconds*interval '1 second' "
                        "WHERE singleton AND holder=:holder AND generation=:generation "
                        "AND expires_at>clock_timestamp() RETURNING generation"
                    ),
                    {"holder": self.holder, "generation": generation, "seconds": LEASE_SECONDS},
                ).scalar_one_or_none()
                if renewed is None or time.monotonic() >= self._valid_until:
                    raise ServiceFault("coordinator_fenced")
            if time.monotonic() >= started + LEASE_SECONDS:
                raise ServiceFault("coordinator_fenced")
            self._valid_until = started + LEASE_SECONDS
            self._renew_at = started + 2
        except ServiceFault:
            self._valid_until = 0
            raise
        except SQLAlchemyError:
            self._valid_until = 0
            raise ServiceFault("storage_unavailable") from None

    def fence(self, connection: Connection, expected_generation: int | None = None) -> int:
        """Require the same live generation before and after out-of-transaction peer I/O."""
        require_schema(connection, runtime=True)
        lock_coordinator(connection, self.delivery.store.settings)
        return self._require_live_lease(connection, expected_generation)

    def fence_under_storage(
        self, connection: Connection, expected_generation: int | None = None
    ) -> int:
        """Fence while the caller holds the storage lock, without taking the coordinator lock."""
        require_schema(connection, runtime=True)
        return self._require_live_lease(connection, expected_generation)

    def _require_live_lease(
        self, connection: Connection, expected_generation: int | None = None
    ) -> int:
        """Validate the signed holder and both clocks under coordinator or storage lock.

        A failed check ends only the lease that it read. If another thread acquired
        a new lease during the check, this caller still fails, but the new lease
        stays usable. Otherwise the service waits until its own lease expires.
        """
        with self._lease_state:
            holder, generation = self.holder, self.generation
        if expected_generation is not None and expected_generation != generation:
            raise ServiceFault("coordinator_fenced")
        try:
            accepted = require_published_lease(
                connection, self.delivery.store.settings, holder, generation
            )
            if time.monotonic() >= self._valid_until:
                raise ServiceFault("coordinator_fenced")
        except ServiceFault:
            with self._lease_state:
                if (self.holder, self.generation) == (holder, generation):
                    self._valid_until = 0
            raise
        return accepted

    @staticmethod
    def _outbox_record(intent: OutgoingDelivery) -> RecordAdmission:
        """Bind the exact installed principal, stable intent ID, and immutable message."""
        encoded = rfc8785.dumps([str(intent.principal_id), intent.message])
        return RecordAdmission("outbox", str(intent.intent_id), hashlib.sha256(encoded).hexdigest())

    def prepare_outgoing(self, intents: tuple[OutgoingDelivery, ...]) -> None:
        """Reserve bounded known outbox identities before any handler or owning SQL runs.

        Besides the ticket 41 first-bound records, an active delivery capture
        reserves each new intent's D1 ``intent_enqueued`` change here, before
        the P1 transaction (decision 7). An intent whose outbox row already
        exists is not reserved: ``enqueue`` deduplicates it and requires its
        published head instead. A reservation never changes SQL.
        """
        self._reserved = {}
        if len(intents) > 25:
            raise ServiceFault("rate_limited", 429)
        for intent in intents:
            validate_record("ProtocolMessage", intent.message)
            if (
                intent.message["kind"] not in {"work.withdraw", "task.cancel"}
                or intent.message["senderAgentId"] != self.delivery.store.settings.instance_id
                or intent.message["networkId"] != self.delivery.store.settings.network_id
            ):
                raise ServiceFault("forbidden", 403)
            if len(rfc8785.dumps(intent.message)) > 1048576:
                raise ServiceFault("payload_too_large", 413)

        def authorize(connection: Connection) -> None:
            self.fence_under_storage(connection)
            for intent in intents:
                if (
                    connection.execute(
                        text("SELECT 1 FROM control.principals WHERE principal_id=:id AND enabled"),
                        {"id": intent.principal_id},
                    ).scalar_one_or_none()
                    is None
                ):
                    raise ServiceFault("forbidden", 403)

        prepare_records(
            self.delivery.store, tuple(self._outbox_record(intent) for intent in intents), authorize
        )
        if intents:
            self._reserved = self._reserve_enqueued(intents)

    def _reserve_enqueued(
        self, intents: tuple[OutgoingDelivery, ...]
    ) -> dict[UUID, PreparedDelivery]:
        """Reserve the D1 intent of every new outbox identity (none when capture is inactive).

        The plan binds only the intent identity (no proposal), so an exact retry
        after a rolled-back P1 re-reserves the identical intent (decision 17).
        Custody failure refuses the whole P1 before any SQL change.
        """
        capture = self.delivery.store.delivery_changes
        reserved: dict[UUID, PreparedDelivery] = {}
        try:
            with self.delivery.store.pools.ordinary.begin() as connection:
                if not capture.active(connection):
                    return reserved
                self.fence(connection)
                for intent in intents:
                    if intent.intent_id in reserved or (
                        connection.execute(
                            text("SELECT 1 FROM control.outbox WHERE intent_id=:id"),
                            {"id": intent.intent_id},
                        ).scalar_one_or_none()
                        is not None
                    ):
                        continue
                    prepared = capture.prepare(
                        connection,
                        "intent_enqueued",
                        intent.intent_id,
                        delivery_change_key(intent.intent_id, "intent_enqueued"),
                        None,
                    )
                    if prepared is not None:
                        reserved[intent.intent_id] = prepared
        except SQLAlchemyError:
            raise ServiceFault("storage_unavailable") from None
        return reserved

    def publish_outgoing(self, intents: tuple[OutgoingDelivery, ...]) -> None:
        """Publish actual outbox completion after its owning transaction commits."""
        publish_records(
            self.delivery.store, tuple(self._outbox_record(intent) for intent in intents)
        )

    def resume_publication(self) -> None:
        """Publish committed but unacknowledged P1, D1, D2 and D3 relays first.

        A source exit after an owning commit and before its terminal leaves the
        relay pending. The next claim or send publishes it before doing new
        work (P1 S, D2 S), so dependents never run ahead of the proof.
        Publication reports only the historical commit: it never reruns a
        handler, re-sends a message or releases a slot. At most
        ``MAX_PUBLICATION_BATCH`` relays are attempted per call; any failure
        refuses this call, and ``publish_due`` resumes the rest.
        """
        capture = self.delivery.store.delivery_changes
        try:
            with self.delivery.store.pools.control.begin() as connection:
                keys = (
                    connection.execute(
                        text(
                            "SELECT change_id FROM control.recovery_delivery_changes "
                            "WHERE terminal_receipt IS NULL "
                            "AND capsule->'plan'->>'operation' = ANY(:operations) "
                            "ORDER BY ordinal LIMIT :limit"
                        ),
                        {
                            "operations": list(COORDINATOR_OPERATIONS),
                            "limit": MAX_PUBLICATION_BATCH,
                        },
                    )
                    .scalars()
                    .all()
                )
            for key in keys:
                capture.publish(UUID(str(key)))
        except SQLAlchemyError:
            self._valid_until = 0
            raise ServiceFault("storage_unavailable") from None

    def process_one(
        self,
        handler: Callable[[dict[str, Any], Connection], list[OutgoingDelivery]],
        *,
        outgoing: tuple[OutgoingDelivery, ...] = (),
    ) -> bool:
        """Commit inbox processing, domain SQL and immutable outbox intents together.

        Under delivery capture (P1) the selected row's published V1 or X1 head
        is required before the claim, and the ``inbox_processed`` intent is
        reserved before any mutation. Custody unavailability refuses the whole
        transaction, so the row stays ``pending`` and its slot stays held. The
        P1 and D1 terminals are published after commit and before this
        returns ``True``; the in-transaction claim gets no record (decision 9).
        """
        self.resume_publication()
        self.prepare_outgoing(outgoing)
        capture = self.delivery.store.delivery_changes
        keys: list[UUID] = []
        try:
            with self.delivery.store.pools.ordinary.begin() as connection:
                generation = self.fence(connection)
                # Every admission/processing path locks usage before disk evidence.
                # Reversing these allows a queued exclusive monitor lock to form
                # a cycle between otherwise compatible shared disk readers.
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                check_disk(connection, dispatch=True)
                row = (
                    connection.execute(
                        text(
                            "SELECT i.receipt_id,i.principal_id,p.body FROM control.inbox i "
                            "JOIN payload.deliveries p ON p.id=i.receipt_id WHERE "
                            "i.state='pending' AND p.body IS NOT NULL "
                            "AND i.history_delete_by IS NOT NULL AND "
                            "coalesce(i.receipt->>'receivedAt',i.receipt->>'recordedAt') "
                            "IS NOT NULL AND "
                            "least(i.history_delete_by,control.retention_history_bound("
                            "coalesce(i.receipt->>'receivedAt',i.receipt->>'recordedAt')::timestamptz),"
                            "coalesce(i.receipt->>'receivedAt',i.receipt->>'recordedAt')::timestamptz"
                            "+:history*interval '1 second')"
                            ">clock_timestamp() "
                            "AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q "
                            "WHERE q.kind='delivery' AND q.record_key=p.id::text) "
                            "AND (i.claim_generation<>:generation OR "
                            "i.claim_until<=clock_timestamp()) "
                            "ORDER BY i.sequence LIMIT 1 FOR UPDATE OF i SKIP LOCKED"
                        ),
                        {
                            "generation": self.generation,
                            "history": self.delivery.store.settings.history_retention_seconds,
                        },
                    )
                    .mappings()
                    .one_or_none()
                )
                if row is None:
                    return False
                receipt_id = row["receipt_id"]
                require_record(self.delivery.store, connection, "inbox", str(receipt_id))
                bind_quota_owner(
                    connection,
                    uuid5(receipt_id, "process-inbox"),
                    hashlib.sha256(rfc8785.dumps(row["body"])).hexdigest(),
                )
                processing = self._prepare_processing(connection, receipt_id)
                connection.execute(
                    text(
                        "UPDATE control.inbox SET claim_generation=:generation,"
                        "claim_until=clock_timestamp()+interval '10 seconds' WHERE receipt_id=:id"
                    ),
                    {"generation": self.generation, "id": receipt_id},
                )
                self._processing_receipt = receipt_id
                intents = handler(dict(row["body"]), connection)
                if len(intents) > 25:
                    raise ServiceFault("rate_limited", 429)
                if outgoing and tuple(self._outbox_record(intent) for intent in intents) != tuple(
                    self._outbox_record(intent) for intent in outgoing
                ):
                    raise ServiceFault("conflict", 409)
                created: list[str] = []
                for intent in intents:
                    key = self._stage(connection, intent)
                    if key is not None:
                        created.append(str(intent.intent_id))
                        keys.append(key)
                # Check again after trusted handler SQL, including lease expiry.
                self.fence(connection)
                connection.execute(
                    text("UPDATE control.inbox SET state='processed' WHERE receipt_id=:id"),
                    {"id": receipt_id},
                )
                self._release(connection, row["principal_id"], "inbox")
                if processing is not None:
                    prepared, before = processing
                    after = self._processed_state(connection, before, generation, created)
                    capture.save(connection, prepared, after)
                    keys.append(prepared.key)
            self.publish_outgoing(tuple(intents))
            # D1 terminals first, then the P1 terminal that names them.
            for key in keys:
                capture.publish(key)
            return True
        except SQLAlchemyError:
            self._valid_until = 0
            raise ServiceFault("storage_unavailable") from None
        finally:
            self._processing_receipt = None
            self._reserved = {}

    def _prepare_processing(
        self, connection: Connection, receipt_id: UUID
    ) -> tuple[PreparedDelivery, InboxReceiptState] | None:
        """Require the row's published V1/X1 head and reserve its P1 change (or ``None``).

        ``None`` means delivery capture is inactive and legacy behaviour is
        kept. An unpublished, gapped or unadopted row denies with
        ``journal_capture_pending`` and nothing is claimed.
        """
        capture = self.delivery.store.delivery_changes
        head = capture.head(connection, "inbox", receipt_id)
        if head is None:
            return None
        before = head.state
        if not isinstance(before, InboxReceiptState) or before.state != "pending":
            raise ServiceFault("journal_conflict", 409)
        prepared = capture.prepare(
            connection,
            "inbox_processed",
            receipt_id,
            delivery_change_key(receipt_id, "inbox_processed"),
            before,
            parent_hash=head.record_hash,
        )
        if prepared is None:
            raise ServiceFault("journal_capture_pending")
        return prepared, before

    def _processed_state(
        self,
        connection: Connection,
        before: InboxReceiptState,
        generation: int,
        created: list[str],
    ) -> InboxReceiptState:
        """Build the P1 result: processed by this fenced holder, one inbox slot released."""
        try:
            return InboxReceiptState.model_validate(
                dict(before)
                | {
                    "state": "processed",
                    "processing": ProcessingFacts(
                        route="coordinator",
                        coordinatorGeneration=generation,
                        holderId=str(self.holder),
                        intentIds=sorted(created),
                    ),
                    "queue": observe_queue(connection, UUID(before.principalId), "inbox", -1),
                    "quotaChangeId": _storage_change(connection),
                }
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None

    def enqueue(self, connection: Connection, intent: OutgoingDelivery) -> None:
        """Add an exact retry-safe protocol message within the domain transaction.

        The caller must already hold the global storage lock. This is installed
        runtime code, never an API allowing publishers to choose accounting IDs.
        Under delivery capture the intent must have been reserved by
        ``prepare_outgoing`` (D1); its relay is published by ``process_one``
        or, for a direct caller, by ``resume_publication``/``publish_due``.
        D2 refuses the intent until that terminal exists.
        """
        self._stage(connection, intent)

    def _stage(self, connection: Connection, intent: OutgoingDelivery) -> UUID | None:
        """Stage one outbox intent; return its D1 change key when a captured row was created."""
        validate_record("ProtocolMessage", intent.message)
        if intent.message["kind"] not in {"work.withdraw", "task.cancel"}:
            raise ServiceFault("content_reference_required", 403)
        if (
            intent.message["senderAgentId"] != self.delivery.store.settings.instance_id
            or intent.message["networkId"] != self.delivery.store.settings.network_id
        ):
            raise ServiceFault("forbidden", 403)
        encoded = rfc8785.dumps(intent.message)
        if len(encoded) > 1048576:
            raise ServiceFault("payload_too_large", 413)
        require_schema(connection, runtime=True)
        # Durable staging does not require leadership. It still depends on
        # published fencing for the exact source generation held under storage.
        current = connection.execute(
            text("SELECT generation,holder FROM control.coordinator WHERE singleton")
        ).one()
        require_capture_barrier(
            connection, self.delivery.store.settings, current.generation, holder=current.holder
        )
        capture = self.delivery.store.delivery_changes
        captured = capture.active(connection)
        digest = hashlib.sha256(encoded).hexdigest()
        existing = (
            connection.execute(
                text("SELECT body_sha256,principal_id FROM control.outbox WHERE intent_id=:id"),
                {"id": intent.intent_id},
            )
            .mappings()
            .one_or_none()
        )
        if existing is not None:
            if existing["body_sha256"] != digest or existing["principal_id"] != intent.principal_id:
                raise ServiceFault("conflict", 409)
            if captured:
                # A deduplicated intent is a dependent use of its earlier D1 (or
                # X1) record: it needs the published head, never a second row.
                capture.require_published(connection, "outbox", intent.intent_id)
            return None
        prepared = self._reserved.get(intent.intent_id) if captured else None
        if captured and prepared is None:
            # Decision 7: no captured intent row without a reservation before SQL.
            raise ServiceFault("journal_capture_pending")
        collected = datetime.now(UTC)
        bind_quota_owner(
            connection,
            uuid5(intent.intent_id, "outbox-enqueue"),
            self._outbox_record(intent).binding,
        )
        reserve_queue(connection, intent.principal_id, "outbox")
        # Includes bounded future claim/effect/receipt metadata, independent of payload bytes.
        charge(connection, 2048, len(encoded))
        first_until = complete_record(
            self.delivery.store,
            connection,
            "outbox",
            str(intent.intent_id),
            encoded,
            {"principalId": str(intent.principal_id)},
            binding=self._outbox_record(intent).binding,
        )
        history_until = min(
            first_until or datetime.max.replace(tzinfo=UTC),
            pin_history(
                connection,
                collected,
                self.delivery.store.settings.history_retention_seconds,
            ),
        )
        connection.execute(
            text("INSERT INTO payload.deliveries VALUES (:id,CAST(:body AS jsonb))"),
            {"id": intent.intent_id, "body": encoded.decode()},
        )
        connection.execute(
            text(
                "INSERT INTO control.outbox(intent_id,principal_id,body_sha256,"
                "collected_at,history_delete_by) "
                "VALUES (:id,:principal,:digest,:collected,:history_until)"
            ),
            {
                "id": intent.intent_id,
                "principal": intent.principal_id,
                "digest": digest,
                "collected": collected,
                "history_until": history_until,
            },
        )
        connection.execute(text("SELECT pg_notify('mycelial_delivery','')"))
        if prepared is None:
            return None
        after = self._enqueued_state(connection, intent, digest, collected, history_until)
        capture.save(connection, prepared, after)
        self._reserved.pop(intent.intent_id, None)
        return prepared.key

    def _enqueued_state(
        self,
        connection: Connection,
        intent: OutgoingDelivery,
        digest: str,
        collected: datetime,
        history_until: datetime,
    ) -> OutboxIntentState:
        """Build the D1 result from the committed row: identity, digest, clocks, slot +1.

        Only the message identity (``messageId``, kind, recipient) is kept;
        the body itself stays in ``payload.deliveries``.
        """
        record = self._outbox_record(intent).identifier(self.delivery.store)
        first_bound = connection.execute(
            text("SELECT 1 FROM control.recovery_retention_records WHERE record_id=:id"),
            {"id": record},
        ).scalar_one_or_none()
        try:
            return OutboxIntentState(
                intentId=str(intent.intent_id),
                principalId=str(intent.principal_id),
                messageId=intent.message["messageId"],
                messageKind=intent.message["kind"],
                recipientAgentId=intent.message["recipientAgentId"],
                bodySha256=digest,
                collectedAt=_utc(collected),
                historyDeleteBy=_utc(history_until),
                state="pending",
                attempt=0,
                processingReceiptId=None
                if self._processing_receipt is None
                else str(self._processing_receipt),
                firstBoundRecordId=None if first_bound is None else str(record),
                quotaChangeId=_storage_change(connection),
                queue=observe_queue(connection, intent.principal_id, "outbox", 1),
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None

    @staticmethod
    def _release(connection: Connection, principal: UUID, queue: str) -> None:
        # queue comes exclusively from fixed local call sites.
        if queue not in {"inbox", "outbox"}:
            raise ValueError("invalid_queue")
        decrements = {
            "inbox": int(queue == "inbox"),
            "outbox": int(queue == "outbox"),
            "principal": principal,
        }
        connection.execute(
            text(
                "UPDATE control.delivery_usage SET inbox=inbox-:inbox,outbox=outbox-:outbox "
                "WHERE singleton"
            ),
            decrements,
        )
        connection.execute(
            text(
                "UPDATE control.delivery_publishers SET inbox=inbox-:inbox,outbox=outbox-:outbox "
                "WHERE principal_id=:principal"
            ),
            decrements,
        )

    def dispatch_one(self, transport: Callable[[dict[str, Any]], dict[str, Any]]) -> bool:
        """Fence/record an attempt, close SQL, then deliver an unchanged message.

        A dispatch committed before a lease change is in flight, not proof of an
        external effect. Lost responses remain uncertain and retry only the same
        message identity with fresh authentication at the transport boundary.

        Under delivery capture the D2 ``send_claimed`` terminal is published
        after the claim commits and before ``transport`` runs; a D3
        ``send_recorded`` change is written only for a validated receipt and
        published before this returns ``True``. Every other outcome (lost
        reply, transport fault, invalid response, refused D3) writes nothing:
        the intent stays ``uncertain`` and keeps its slot (D4, decision 10).
        """
        if not self.compatibility_only:
            if self.authority is None:
                raise ServiceFault("authority_unconfigured")
            if self.policy is None or self.policy_context is None:
                raise ServiceFault("policy_unconfigured")
        self.resume_publication()
        capture = self.delivery.store.delivery_changes
        permit = None
        selected = None
        generation: int | None = None
        if self.authority is not None:
            try:
                with self.delivery.store.pools.ordinary.begin() as connection:
                    generation = self.fence(connection)
                    selected = (
                        connection.execute(
                            text(
                                "SELECT o.intent_id,p.body FROM control.outbox o JOIN "
                                "payload.deliveries p "
                                "ON p.id=o.intent_id WHERE o.state<>'recorded' "
                                "AND p.body IS NOT NULL "
                                "AND o.history_delete_by IS NOT NULL AND "
                                "o.collected_at IS NOT NULL AND "
                                "least(o.history_delete_by,control.retention_history_bound(o.collected_at),"
                                "o.collected_at+:history*interval '1 second')>clock_timestamp() "
                                "AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q "
                                "WHERE q.kind='delivery' AND q.record_key=p.id::text) AND "
                                "o.due_at<=clock_timestamp() AND "
                                "(o.claim_generation<>:generation OR "
                                "o.claim_until<=clock_timestamp()) "
                                "ORDER BY o.due_at,o.intent_id LIMIT 1"
                            ),
                            {
                                "generation": generation,
                                "history": self.delivery.store.settings.history_retention_seconds,
                            },
                        )
                        .mappings()
                        .one_or_none()
                    )
                if selected is None:
                    return False
                permit = self.authority.verify(
                    UUID(selected["body"]["senderAgentId"]),
                    UUID(selected["body"]["recipientAgentId"]),
                )
            except SQLAlchemyError:
                raise ServiceFault("storage_unavailable") from None
        try:
            with self.delivery.store.pools.ordinary.begin() as connection:
                generation = self.fence(connection, generation)
                # Keep the global order: coordinator, usage, then disk evidence.
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                check_disk(connection, dispatch=True)
                row = (
                    connection.execute(
                        text(
                            "SELECT o.intent_id,o.body_sha256,o.attempt_generation,o.collected_at,"
                            "o.history_delete_by,p.body "
                            "FROM control.outbox o JOIN payload.deliveries p "
                            "ON p.id=o.intent_id "
                            "WHERE o.state<>'recorded' AND p.body IS NOT NULL "
                            "AND o.history_delete_by IS NOT NULL AND "
                            "o.collected_at IS NOT NULL AND "
                            "least(o.history_delete_by,control.retention_history_bound(o.collected_at),"
                            "o.collected_at+:history*interval '1 second')>clock_timestamp() "
                            "AND NOT EXISTS(SELECT 1 FROM control.retention_quarantine q "
                            "WHERE q.kind='delivery' AND q.record_key=p.id::text) "
                            "AND o.due_at<=clock_timestamp() "
                            "AND (o.claim_generation<>:generation OR "
                            "o.claim_until<=clock_timestamp()) "
                            "ORDER BY o.due_at,o.intent_id LIMIT 1 FOR UPDATE OF o SKIP LOCKED"
                        ),
                        {
                            "generation": generation,
                            "history": self.delivery.store.settings.history_retention_seconds,
                        },
                    )
                    .mappings()
                    .one_or_none()
                )
                if row is None:
                    return False
                if self.authority is not None and permit is not None:
                    if selected is None or selected["intent_id"] != row["intent_id"]:
                        return False
                    self.authority.assert_current(connection, permit)
                if self.policy is not None and self.policy_context is not None:
                    operation, facts = self.policy_context(connection, dict(row["body"]))
                    snapshot = self.policy.decide(connection, operation, facts)
                    self.policy.assert_current(connection, snapshot)
                attempt = row["attempt_generation"] + 1
                claim = self._prepare_claim(
                    connection, row["intent_id"], row["attempt_generation"], attempt
                )
                claim_until = connection.execute(
                    text(
                        "UPDATE control.outbox SET state='uncertain',claim_generation=:generation,"
                        "attempt_generation=:attempt,claim_until=clock_timestamp()+interval '10 "
                        "seconds',"
                        "due_at=clock_timestamp()+interval '1 second' WHERE intent_id=:id "
                        "RETURNING claim_until"
                    ),
                    {"id": row["intent_id"], "generation": generation, "attempt": attempt},
                ).scalar_one()
                if claim is not None:
                    after = self._claimed_state(
                        connection, claim.before, attempt, generation, claim_until
                    )
                    capture.save(connection, claim.prepared, after)
            # A slow commit cannot outlive the conservative monotonic lease.
            if time.monotonic() >= self._valid_until or generation != self.generation:
                raise ServiceFault("coordinator_fenced")
            if claim is not None:
                # D2: the spent claim is proven before any transport I/O.
                capture.publish(claim.prepared.key)
            with self.delivery.store.pools.ordinary.begin() as connection:
                require_record(self.delivery.store, connection, "outbox", str(row["intent_id"]))
                require_history(
                    connection,
                    row["collected_at"],
                    pinned=row["history_delete_by"],
                    local_seconds=self.delivery.store.settings.history_retention_seconds,
                )
                if claim is not None:
                    capture.require_change(connection, claim.prepared.key, required=True)
                self.fence(connection, generation)
            if time.monotonic() >= self._valid_until or generation != self.generation:
                raise ServiceFault("coordinator_fenced")
            receipt = transport(dict(row["body"]))
            validate_record("ApiReceipt", receipt)
            if len(rfc8785.dumps(receipt)) > 1024:
                raise ServiceFault("invalid_service_response")
            if (
                receipt["commandId"] != row["body"]["messageId"]
                or receipt["bodySha256"] != row["body_sha256"]
                or receipt["statusPath"]
                != f"/v1/agents/{row['body']['recipientAgentId']}/receipts/{receipt['commandId']}"
            ):
                raise ServiceFault("invalid_service_response")
            recorded: PreparedDelivery | None = None
            with self.delivery.store.pools.ordinary.begin() as connection:
                self.fence(connection, generation)
                connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
                prepared_record = self._prepare_record(
                    connection, row["intent_id"], attempt, generation, receipt
                )
                completed = connection.execute(
                    text(
                        "UPDATE control.outbox SET state='recorded',receipt=CAST(:receipt AS "
                        "jsonb) "
                        "WHERE intent_id=:id AND state='uncertain' AND "
                        "claim_generation=:generation "
                        "AND attempt_generation=:attempt RETURNING principal_id"
                    ),
                    {
                        "id": row["intent_id"],
                        "generation": generation,
                        "attempt": attempt,
                        "receipt": rfc8785.dumps(receipt).decode(),
                    },
                ).scalar_one_or_none()
                if completed is None:
                    raise ServiceFault("coordinator_fenced")
                self._release(connection, completed, "outbox")
                if prepared_record is not None:
                    recorded, claimed, receipt_facts = prepared_record
                    after = self._recorded_state(connection, claimed, receipt_facts)
                    capture.save(connection, recorded, after)
            if recorded is not None:
                # D3: queue reuse and acknowledgement follow the terminal.
                capture.publish(recorded.key)
            return True
        except SQLAlchemyError:
            self._valid_until = 0
            raise ServiceFault("storage_unavailable") from None

    def _prepare_claim(
        self, connection: Connection, intent_id: UUID, previous: int, attempt: int
    ) -> _Claim | None:
        """Require the intent's published head (D1, X1 or the previous D2) and reserve D2.

        ``None`` means delivery capture is inactive. The head must be the same
        non-recorded attempt that SQL holds; otherwise the history and the row
        disagree and the claim is refused (``journal_conflict``). Each attempt
        has its own key ``uuid5(intent, "send_claimed:<attempt>")`` (decision 17).
        """
        capture = self.delivery.store.delivery_changes
        head = capture.head(connection, "outbox", intent_id)
        if head is None:
            return None
        before = head.state
        if (
            not isinstance(before, OutboxIntentState)
            or before.state == "recorded"
            or before.attempt != previous
            or before.messageId is None
        ):
            raise ServiceFault("journal_conflict", 409)
        prepared = capture.prepare(
            connection,
            "send_claimed",
            intent_id,
            delivery_change_key(intent_id, "send_claimed", attempt),
            before,
            parent_hash=head.record_hash,
        )
        if prepared is None:
            raise ServiceFault("journal_capture_pending")
        return _Claim(prepared, before)

    def _claimed_state(
        self,
        connection: Connection,
        before: OutboxIntentState,
        attempt: int,
        generation: int,
        claim_until: datetime,
    ) -> OutboxIntentState:
        """Build the D2 result: the spent, possibly ambiguous attempt of this holder."""
        try:
            return OutboxIntentState.model_validate(
                dict(before)
                | {
                    "state": "uncertain",
                    "attempt": attempt,
                    "claim": ClaimFacts(
                        coordinatorGeneration=generation,
                        holderId=str(self.holder),
                        claimUntil=_utc(claim_until),
                    ),
                    "receipt": None,
                    "queue": observe_queue(connection, UUID(before.principalId), "outbox", 0),
                    # Nothing is charged before the relay; ``save`` names the
                    # storage change of the relay charge (decision 40).
                    "quotaChangeId": None,
                }
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None

    def _prepare_record(
        self,
        connection: Connection,
        intent_id: UUID,
        attempt: int,
        generation: int,
        receipt: dict[str, Any],
    ) -> tuple[PreparedDelivery, OutboxIntentState, SendReceiptFacts] | None:
        """Reserve D3 for a validated receipt of this holder's published claim.

        ``None`` means delivery capture is inactive. The published head must be
        this exact attempt's D2 claim; a newer claim means this holder was
        fenced. A receipt whose facts don't fit the closed types is treated as
        an invalid response: nothing is recorded and the intent stays
        ``uncertain``. ``statusPath`` was checked by the caller and is dropped.
        """
        capture = self.delivery.store.delivery_changes
        head = capture.head(connection, "outbox", intent_id)
        if head is None:
            return None
        before = head.state
        if (
            not isinstance(before, OutboxIntentState)
            or before.state != "uncertain"
            or before.attempt != attempt
            or before.claim is None
            or before.claim.coordinatorGeneration != generation
            or before.claim.holderId != str(self.holder)
        ):
            raise ServiceFault("coordinator_fenced")
        try:
            facts = SendReceiptFacts(
                receiptId=receipt["receiptId"],
                commandId=receipt["commandId"],
                bodySha256=receipt["bodySha256"],
                recordedAt=receipt["recordedAt"],
            )
        except ValidationError, ValueError:
            raise ServiceFault("invalid_service_response") from None
        prepared = capture.prepare(
            connection,
            "send_recorded",
            intent_id,
            delivery_change_key(intent_id, "send_recorded", attempt),
            before,
            parent_hash=head.record_hash,
        )
        if prepared is None:
            raise ServiceFault("journal_capture_pending")
        return prepared, before, facts

    @staticmethod
    def _recorded_state(
        connection: Connection, before: OutboxIntentState, facts: SendReceiptFacts
    ) -> OutboxIntentState:
        """Build the D3 result: the validated receipt recorded, one outbox slot released."""
        try:
            return OutboxIntentState.model_validate(
                dict(before)
                | {
                    "state": "recorded",
                    "receipt": facts,
                    "queue": observe_queue(connection, UUID(before.principalId), "outbox", -1),
                    # ``save`` names the storage change of the relay charge
                    # (decision 40).
                    "quotaChangeId": None,
                }
            )
        except ValidationError:
            raise ServiceFault("journal_invalid_request", 400) from None

    def poll(
        self,
        handler: Callable[[dict[str, Any], Connection], list[OutgoingDelivery]] | None = None,
        transport: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    ) -> None:
        """Maintain fenced leadership; owning features install processing/dispatch later.

        Called every second, including reconnect. Notifications are optional hints;
        all actionable state is read from durable tables by process/dispatch methods.
        """
        if time.monotonic() >= self._valid_until:
            if not self.acquire():
                return
        elif time.monotonic() >= self._renew_at:
            self.renew()
        for _ in range(25):
            processed = handler is not None and self.process_one(handler)
            sent = transport is not None and self.dispatch_one(transport)
            if not processed and not sent:
                break
