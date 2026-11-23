"""Closed source facts for independently retained delivery transitions (ticket 48).

Every state in this module is deliberately narrow. It carries only UUIDs,
SHA-256 digests, receipt sequences, attempt and coordinator generations,
closed literal states, signed queue deltas and explicit UTC clocks. Message
and event bodies, payload references, status paths, credentials, DPoP proofs
and free-text reasons stay in their protected owners and are never accepted
here: ``extra="forbid"`` and strict typing reject them during validation.
Publisher-chosen strings (an event ``sourceId``, ``eventId`` and ``typeRef``)
are retained only as SHA-256 digests (decision 12); ``publisher_digest`` is
the single way to produce them.

Each operation maps to one or two journal entity families (only X1 adoption
may name either), one state kind, one mandatory rule, one fixed scope set and
one signed queue delta. The mapping is frozen by the ticket 48 delivery
matrix (V1-V3, P1-P3, D1-D3, X1). V4, V5, P4, D4, D5, Q1-Q5 and X2-X5 are
guards over these records and add no operation here.

**A missing receipt never proves non-delivery.** No transition below moves an
outbox intent to ``recorded`` without a validated recipient receipt, and no
transition refunds a queue slot for a failed, lost or uncertain send.
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta
from typing import Annotated, Any, Literal, Self
from uuid import UUID, uuid5

import rfc8785
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

DeliveryOperation = Literal[
    "receipt_recorded",  # V1: DeliveryStore._receive_event records a pending event receipt.
    "message_received",  # V2: WorkStore._receipt records and processes a work message.
    "stop_received",  # V3: WorkStore._stop_receipt records a requester stop (mandatory).
    "inbox_processed",  # P1: DeliveryCoordinator.process_one processes a pending receipt.
    "event_ingested",  # P2: ReassessmentStore.ingest routes a pending event.
    "event_expired",  # P3: ReassessmentStore.ingest expires a pending event (mandatory).
    "intent_enqueued",  # D1: DeliveryCoordinator.enqueue stages one outbox intent.
    "send_claimed",  # D2: DeliveryCoordinator.dispatch_one claims one send attempt.
    "send_recorded",  # D3: dispatch_one records a validated recipient receipt.
    "delivery_adopted",  # X1: bounded adoption of a row committed before enrollment.
]
DeliveryFamily = Literal["inbox", "outbox"]
DeliveryKind = Literal["inbox_receipt", "outbox_intent"]
DeliveryScope = Literal["accounting", "delivery"]
MandatoryRule = Literal["always", "never"]
QueueDelta = Literal[-1, 0, 1]

# Stable change keys may be UUIDv5 derivations for an irreversible exact retry.
DeliveryChangeId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[45][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
# Protocol identities (receipts, messages, agents) and journal entity
# identities are UUIDv4 only.
DeliveryId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
# An outbox ``intent_id`` is chosen by installed handler code and may be any
# canonical UUID version; its journal subject is ``delivery_subject``'s v4 form.
DeliveryRowId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
DeliveryDigest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
_Sequence = Annotated[int, Field(ge=1, le=2**53 - 1)]
_Attempt = Annotated[int, Field(ge=0, le=2**53 - 1)]
_Generation = Annotated[int, Field(ge=1, le=2**53 - 1)]

# Canonical size bounds. The relay table check (24 KiB) exceeds the capsule bound
# with room for the JSON wrapper, so a valid capsule can always be stored.
MAX_PLAN_BYTES = 8192
MAX_CAPSULE_BYTES = 16384
# Matrix bounds: one P1 handler enqueues at most 25 outbox intents (D1), and one
# P2 ingest wakes at most 64 goals and 64 evaluations.
MAX_PROCESSED_INTENTS = 25
MAX_WOKEN_GOALS = 64
# The SQL check constraints of control.delivery_usage and delivery_publishers.
MAX_QUEUE_TOTAL = 10_000
MAX_QUEUE_PUBLISHER = 1_000

STOP_KINDS = frozenset({"work.withdraw", "task.cancel"})
MessageKind = Literal[
    "work.request", "work.withdraw", "request.decision", "task.cancel", "task.input", "task.report"
]


def _utc_clock(value: str) -> str:
    """Accept only an explicit UTC ISO-8601 instant; never a local or naive clock."""
    if datetime.fromisoformat(value).utcoffset() != timedelta(0):
        raise ValueError("delivery_clock_requires_utc")
    return value


DeliveryClock = Annotated[str, Field(min_length=20, max_length=40), AfterValidator(_utc_clock)]


def publisher_digest(value: Any) -> str:
    """Digest one publisher-chosen value; the raw string never enters a record.

    ``value`` is a source or event identifier string, or a ``typeRef`` object.
    It is hashed over its RFC 8785 canonical JSON form, so equal values always
    give the same digest and a digest never reveals the original text.
    """
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


# Dedicated namespace for outbox journal subjects of non-v4 intent IDs.
OUTBOX_SUBJECT_NAMESPACE = UUID("3c8e6b52-1f0a-4d7e-9b3a-5e2c71d4a816")


def delivery_subject(family: DeliveryFamily, row_id: str | UUID) -> UUID:
    """Name the journal subject of one inbox receipt or outbox intent row.

    Journal entity identities accept only UUIDv4. Inbox receipt IDs are always
    v4 and are their own subject. An outbox ``intent_id`` chosen by installed
    handler code may be another version; it is then mapped to a deterministic
    UUIDv5 digest re-shaped as v4 (as ``provider_decision_subject`` does), so
    every relay and gap of one row shares one subject across retries.
    """
    value = UUID(str(row_id))
    if value.version == 4:
        return value
    if family == "inbox":
        raise ValueError("delivery_inbox_subject_version")
    derived = uuid5(OUTBOX_SUBJECT_NAMESPACE, str(value))
    return UUID(bytes=derived.bytes, version=4)


def delivery_change_key(
    row_id: str | UUID, operation: DeliveryOperation, attempt: int | None = None
) -> UUID:
    """Return the frozen change key of one delivery operation (decisions 13 and 17).

    One-shot operations use ``uuid5(row, operation)``; X1 adoption uses
    ``uuid5(row, "adopted")``; D2 and D3 use ``uuid5(intent, f"{op}:{attempt}")``
    so each send attempt has its own key. An exact retry or restart reuses the
    same key. ``attempt`` is required exactly for D2 and D3.
    """
    owner = UUID(str(row_id))
    if (operation in {"send_claimed", "send_recorded"}) != (attempt is not None):
        raise ValueError("delivery_attempt_key")
    if attempt is not None:
        if type(attempt) is not int or attempt < 1:
            raise ValueError("delivery_attempt_key")
        return uuid5(owner, f"{operation}:{attempt}")
    if operation == "delivery_adopted":
        return uuid5(owner, "adopted")
    return uuid5(owner, operation)


def stop_after_gap_key(receipt_id: str | UUID) -> UUID:
    """Return the key of the ordinary stop receipt recorded after a V3 gap (decision 20).

    The gapped V3 change may already hold a reserved intent in custody under
    ``uuid5(receipt, "stop_received")``, so the later ordinary record needs a
    distinct, still deterministic key.
    """
    return uuid5(UUID(str(receipt_id)), "stop_received:after_gap")


class _DeliveryFacts(BaseModel):
    """Reject unknown fields, coercion and mutation after validation."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class QueueFacts(_DeliveryFacts):
    """The signed queue delta of one change and the counters observed after it.

    ``delta`` is this change's own effect on the delivery queue counters
    (``+1`` reserve, ``-1`` release, ``0`` none or net zero). ``totalAfter`` and
    ``publisherAfter`` are the aggregate and per-principal counters read under
    the storage lock after the change; they are observed, never chained
    between records (decision 8), so exact retries survive counters moved by
    other work.
    """

    queue: Literal["inbox", "outbox"]
    delta: QueueDelta
    totalAfter: int = Field(ge=0, le=MAX_QUEUE_TOTAL)
    publisherAfter: int = Field(ge=0, le=MAX_QUEUE_PUBLISHER)

    @model_validator(mode="after")
    def bounded(self) -> Self:
        """Require that a reservation leaves at least one held slot on both counters."""
        if self.delta == 1 and (self.totalAfter < 1 or self.publisherAfter < 1):
            raise ValueError("delivery_queue_reservation")
        return self


class ProcessingFacts(_DeliveryFacts):
    """How one pending inbox receipt was processed (P1, P2 or P3)."""

    route: Literal["coordinator", "ingest", "expiry"]
    coordinatorGeneration: _Generation | None = None
    holderId: DeliveryId | None = None
    intentIds: list[DeliveryRowId] = Field(default_factory=list, max_length=MAX_PROCESSED_INTENTS)
    goalIds: list[DeliveryId] = Field(default_factory=list, max_length=MAX_WOKEN_GOALS)
    evaluationIds: list[DeliveryId] = Field(default_factory=list, max_length=MAX_WOKEN_GOALS)
    expiredBound: Literal["content_removed", "history_bound", "expires_at"] | None = None

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Tie each route to exactly the facts its owner can know."""
        for values in (self.intentIds, self.goalIds, self.evaluationIds):
            if len(set(values)) != len(values) or values != sorted(values):
                raise ValueError("delivery_processing_ids")
        fenced = self.coordinatorGeneration is not None and self.holderId is not None
        if self.route == "coordinator":
            if not fenced or self.goalIds or self.evaluationIds or self.expiredBound:
                raise ValueError("delivery_processing_coordinator")
        elif self.route == "ingest":
            if (
                self.coordinatorGeneration is not None
                or self.holderId is not None
                or self.intentIds
                or self.expiredBound
            ):
                raise ValueError("delivery_processing_ingest")
        elif (
            self.expiredBound is None
            or self.coordinatorGeneration is not None
            or self.holderId is not None
            or self.intentIds
            or self.goalIds
            or self.evaluationIds
        ):
            raise ValueError("delivery_processing_expiry")
        return self


class InboxReceiptState(_DeliveryFacts):
    """One ``control.inbox`` receipt: identity, digests, clocks and processing state.

    Event receipts keep only digests of the publisher's source, event and type
    identifiers. Message receipts keep the sender agent, ``messageId`` and the
    closed message kind. ``firstBoundRecordId`` names the ticket 41 first-bound
    record and ``quotaChangeId`` the ticket 44 storage quota change of the
    transaction that produced this state (``None`` when it charged nothing).
    Adopted rows (``origin="pre_enrollment"``) record current SQL facts only;
    a fact that SQL no longer holds (a removed body's message kind) stays
    ``None`` and is never guessed.
    """

    kind: Literal["inbox_receipt"] = "inbox_receipt"
    receiptId: DeliveryId
    principalId: DeliveryId
    channel: Literal["event", "message"]
    sourceSha256: DeliveryDigest | None = None
    eventSha256: DeliveryDigest | None = None
    typeSha256: DeliveryDigest | None = None
    senderAgentId: DeliveryId | None = None
    messageId: DeliveryId | None = None
    messageKind: MessageKind | None = None
    bodySha256: DeliveryDigest
    receiptSequence: _Sequence
    receivedAt: DeliveryClock
    historyDeleteBy: DeliveryClock | None = None
    state: Literal["pending", "processed"]
    disposition: Literal["expired_content"] | None = None
    safety: bool | None
    origin: Literal["captured", "pre_enrollment"] = "captured"
    firstBoundRecordId: DeliveryId | None = None
    quotaChangeId: DeliveryChangeId | None = None
    processing: ProcessingFacts | None = None
    queue: QueueFacts

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Keep channel identities, processing facts and the queue name consistent."""
        event = (self.sourceSha256, self.eventSha256, self.typeSha256)
        message = (self.senderAgentId, self.messageId)
        if self.channel == "event":
            if None in event or message != (None, None) or self.messageKind is not None:
                raise ValueError("delivery_inbox_event_facts")
            if self.safety is not None and self.safety:
                raise ValueError("delivery_inbox_event_safety")
        elif event != (None, None, None) or None in message:
            raise ValueError("delivery_inbox_message_facts")
        captured = self.origin == "captured"
        if captured and (self.safety is None or self.historyDeleteBy is None):
            raise ValueError("delivery_inbox_captured_facts")
        if captured and self.channel == "message" and self.messageKind is None:
            raise ValueError("delivery_inbox_captured_facts")
        if self.safety and (self.messageKind not in STOP_KINDS or self.state != "processed"):
            raise ValueError("delivery_inbox_safety")
        if self.disposition is not None and self.state != "processed":
            raise ValueError("delivery_inbox_disposition")
        if self.processing is not None and self.state != "processed":
            raise ValueError("delivery_inbox_processing")
        if self.queue.queue != "inbox":
            raise ValueError("delivery_queue_name")
        return self


class ClaimFacts(_DeliveryFacts):
    """The fenced send claim of one outbox attempt (D2).

    ``holderId`` is the coordinator process identity. The outbox table keeps
    only the claim generation, so an adopted claim has no holder.
    """

    coordinatorGeneration: _Generation
    holderId: DeliveryId | None = None
    claimUntil: DeliveryClock | None = None


class SendReceiptFacts(_DeliveryFacts):
    """The validated recipient ``ApiReceipt`` of one send (D3).

    ``statusPath`` is validated by the owner and dropped (decision 10): it is
    derivable from the recipient and ``commandId``.
    """

    receiptId: DeliveryId
    commandId: DeliveryId
    bodySha256: DeliveryDigest
    recordedAt: DeliveryClock


class OutboxIntentState(_DeliveryFacts):
    """One ``control.outbox`` intent: message identity, attempts, claim and receipt.

    ``processingReceiptId`` names the P1 inbox receipt whose transaction
    enqueued it. Adopted rows whose message body was removed keep the message
    identity ``None``; such an intent can never be selected for dispatch.
    """

    kind: Literal["outbox_intent"] = "outbox_intent"
    intentId: DeliveryRowId
    principalId: DeliveryId
    messageId: DeliveryId | None
    messageKind: Literal["work.withdraw", "task.cancel"] | None
    recipientAgentId: DeliveryId | None
    bodySha256: DeliveryDigest
    collectedAt: DeliveryClock | None
    historyDeleteBy: DeliveryClock | None = None
    state: Literal["pending", "uncertain", "recorded"]
    attempt: _Attempt
    claim: ClaimFacts | None = None
    receipt: SendReceiptFacts | None = None
    origin: Literal["captured", "pre_enrollment"] = "captured"
    processingReceiptId: DeliveryId | None = None
    firstBoundRecordId: DeliveryId | None = None
    quotaChangeId: DeliveryChangeId | None = None
    queue: QueueFacts

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Only a validated receipt records a send; a claim precedes every receipt."""
        identity = (self.messageId, self.messageKind, self.recipientAgentId)
        captured = self.origin == "captured"
        if captured and (
            None in identity or self.collectedAt is None or self.historyDeleteBy is None
        ):
            raise ValueError("delivery_outbox_captured_facts")
        if len({value is None for value in identity}) != 1:
            raise ValueError("delivery_outbox_message_facts")
        if self.state == "pending":
            if self.attempt != 0 or self.claim is not None or self.receipt is not None:
                raise ValueError("delivery_outbox_pending")
        elif self.attempt < 1 or self.claim is None:
            raise ValueError("delivery_outbox_claim_required")
        if (self.state == "recorded") != (self.receipt is not None):
            raise ValueError("delivery_outbox_receipt")
        if (
            captured
            and self.claim is not None
            and (self.claim.holderId is None or self.claim.claimUntil is None)
        ):
            raise ValueError("delivery_outbox_claim_facts")
        if self.receipt is not None and (
            self.receipt.bodySha256 != self.bodySha256
            or (self.messageId is not None and self.receipt.commandId != self.messageId)
        ):
            raise ValueError("delivery_outbox_receipt_binding")
        if self.queue.queue != "outbox":
            raise ValueError("delivery_queue_name")
        return self


DeliveryState = Annotated[InboxReceiptState | OutboxIntentState, Field(discriminator="kind")]

# Frozen operation catalogue:
# (families, kind or None for either, mandatory rule, requires a before state,
#  scopes, queue delta).
DELIVERY_OPERATIONS: dict[
    DeliveryOperation,
    tuple[
        tuple[DeliveryFamily, ...],
        DeliveryKind | None,
        MandatoryRule,
        bool,
        tuple[DeliveryScope, ...],
        QueueDelta,
    ],
] = {
    "receipt_recorded": (
        ("inbox",),
        "inbox_receipt",
        "never",
        False,
        ("accounting", "delivery"),
        1,
    ),
    "message_received": (
        ("inbox",),
        "inbox_receipt",
        "never",
        False,
        ("accounting", "delivery"),
        0,
    ),
    "stop_received": (("inbox",), "inbox_receipt", "always", False, ("delivery",), 0),
    "inbox_processed": (("inbox",), "inbox_receipt", "never", True, ("accounting", "delivery"), -1),
    "event_ingested": (("inbox",), "inbox_receipt", "never", True, ("accounting", "delivery"), -1),
    "event_expired": (("inbox",), "inbox_receipt", "always", True, ("accounting", "delivery"), -1),
    "intent_enqueued": (
        ("outbox",),
        "outbox_intent",
        "never",
        False,
        ("accounting", "delivery"),
        1,
    ),
    "send_claimed": (("outbox",), "outbox_intent", "never", True, ("delivery",), 0),
    "send_recorded": (("outbox",), "outbox_intent", "never", True, ("accounting", "delivery"), -1),
    "delivery_adopted": (("inbox", "outbox"), None, "never", False, ("accounting", "delivery"), 0),
}
_FAMILY_KIND: dict[DeliveryFamily, DeliveryKind] = {
    "inbox": "inbox_receipt",
    "outbox": "outbox_intent",
}


def mandatory_rule(operation: DeliveryOperation) -> MandatoryRule:
    """Return whether an operation is always or never a mandatory restriction."""
    return DELIVERY_OPERATIONS[operation][2]


def queue_delta(operation: DeliveryOperation) -> QueueDelta:
    """Return the frozen signed queue delta that one operation must record."""
    return DELIVERY_OPERATIONS[operation][5]


def state_row_id(state: DeliveryState) -> str:
    """Return the SQL owning-row key (``receipt_id`` or ``intent_id``) of a state."""
    if isinstance(state, InboxReceiptState):
        return state.receiptId
    return state.intentId


def _canonical_size(model: BaseModel) -> int:
    return len(rfc8785.dumps(model.model_dump(mode="json", exclude_none=True)))


class DeliveryChangePlan(BaseModel):
    """Bind a delivery source operation to its identity, parent and pre-mutation state.

    ``mandatory`` is part of the signed plan so a reader can tell that the
    change was a restriction (a requester stop or an expired event) that
    committed even if custody was unavailable. ``parentHash`` names the
    committed terminal of the previous change of the same row; the custodian
    and the restore reader check that this terminal's ``after`` is ``before``.
    ``afterGapChangeId`` is set only on the ordinary stop receipt recorded
    after a V3 gap (decision 6); it names that gap's first change key.
    """

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    operation: DeliveryOperation
    changeId: DeliveryChangeId
    family: DeliveryFamily
    subjectId: DeliveryId
    mandatory: bool
    parentHash: DeliveryDigest | None = Field(default=None, exclude_if=lambda value: value is None)
    afterGapChangeId: DeliveryChangeId | None = Field(
        default=None, exclude_if=lambda value: value is None
    )
    before: DeliveryState | None
    proposal: DeliveryState | None = Field(default=None, exclude_if=lambda value: value is None)

    @property
    def kind(self) -> DeliveryKind:
        """Return the closed state kind recorded for this operation and family."""
        return _FAMILY_KIND[self.family]

    @property
    def scopes(self) -> list[DeliveryScope]:
        """Return the fixed, canonically sorted scope set of this operation."""
        return list(DELIVERY_OPERATIONS[self.operation][4])

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject foreign snapshots, missing parent links and wrong mandatory flags."""
        families, kind, rule, requires_before, _, _ = DELIVERY_OPERATIONS[self.operation]
        if self.family not in families or (kind is not None and kind != self.kind):
            raise ValueError("delivery_family")
        after_gap = self.afterGapChangeId is not None
        if after_gap and (
            self.operation != "stop_received" or self.changeId == self.afterGapChangeId
        ):
            raise ValueError("delivery_after_gap")
        # Decision 6: the stop recorded after a V3 gap is ordinary; every other
        # operation carries exactly its frozen rule.
        expected = rule == "always" and not after_gap
        if self.mandatory != expected:
            raise ValueError("delivery_mandatory_flag")
        if (self.before is None) == requires_before:
            raise ValueError("delivery_before_required")
        if (self.parentHash is None) == requires_before:
            raise ValueError("delivery_parent_required")
        if self.before is not None:
            if self.before.kind != self.kind:
                raise ValueError("delivery_before_type")
            self._require_subject(self.before)
        if _canonical_size(self) > MAX_PLAN_BYTES:
            raise ValueError("delivery_plan_too_large")
        if self.proposal is not None:
            self.validate_completion(self.proposal)
        return self

    def _require_subject(self, state: DeliveryState) -> None:
        """Require that a state describes exactly this plan's owning row."""
        try:
            subject = delivery_subject(self.family, state_row_id(state))
        except ValueError:
            raise ValueError("delivery_subject_mismatch") from None
        if str(subject) != self.subjectId:
            raise ValueError("delivery_subject_mismatch")

    def validate_completion(self, after: DeliveryState) -> None:
        """Keep the recorded result in the same closed family and monotone history."""
        if after.kind != self.kind:
            raise ValueError("delivery_after_type")
        self._require_subject(after)
        if self.proposal is not None and after != self.proposal:
            raise ValueError("delivery_proposal_mismatch")
        if after.queue.delta != queue_delta(self.operation):
            raise ValueError("delivery_queue_delta")
        # Only adoption creates a pre-enrollment row; later changes keep the
        # origin of their row as an unchanged identity fact.
        if self.before is None and (
            (self.operation == "delivery_adopted") != (after.origin == "pre_enrollment")
        ):
            raise ValueError("delivery_origin")
        before = self.before
        if isinstance(after, InboxReceiptState):
            if before is not None and not isinstance(before, InboxReceiptState):
                raise ValueError("delivery_before_type")
            _validate_inbox(self.operation, before, after)
        else:
            if before is not None and not isinstance(before, OutboxIntentState):
                raise ValueError("delivery_before_type")
            _validate_outbox(self.operation, before, after)


_INBOX_IDENTITY = (
    "receiptId",
    "principalId",
    "channel",
    "sourceSha256",
    "eventSha256",
    "typeSha256",
    "senderAgentId",
    "messageId",
    "messageKind",
    "bodySha256",
    "receiptSequence",
    "receivedAt",
    "historyDeleteBy",
    "safety",
    "origin",
    "firstBoundRecordId",
)


def _validate_inbox(
    operation: DeliveryOperation, before: InboxReceiptState | None, after: InboxReceiptState
) -> None:
    """Check one inbox transition against the frozen matrix row."""
    if before is None:
        if operation == "delivery_adopted":
            if after.processing is not None:
                raise ValueError("delivery_adoption_processing")
            return
        if after.processing is not None or after.disposition is not None:
            raise ValueError("delivery_receipt_facts")
        if operation == "receipt_recorded":
            valid = after.channel == "event" and after.state == "pending" and not after.safety
        elif operation == "message_received":
            valid = (
                after.channel == "message"
                and after.state == "processed"
                and after.safety is False
                and after.messageKind in {"work.request", "task.input"}
            )
        elif operation == "stop_received":
            valid = after.channel == "message" and after.state == "processed" and bool(after.safety)
        else:
            valid = False
        if not valid:
            raise ValueError("delivery_receipt_facts")
        return
    if any(getattr(before, name) != getattr(after, name) for name in _INBOX_IDENTITY):
        raise ValueError("delivery_inbox_identity")
    if before.state != "pending" or after.state != "processed" or after.processing is None:
        raise ValueError("delivery_inbox_processing")
    route = {
        "inbox_processed": "coordinator",
        "event_ingested": "ingest",
        "event_expired": "expiry",
    }.get(operation)
    if route is None or after.processing.route != route:
        raise ValueError("delivery_inbox_processing")
    if operation != "inbox_processed" and after.channel != "event":
        raise ValueError("delivery_inbox_processing")
    if (operation == "event_expired") != (after.disposition == "expired_content"):
        raise ValueError("delivery_inbox_disposition")


_OUTBOX_IDENTITY = (
    "intentId",
    "principalId",
    "messageId",
    "messageKind",
    "recipientAgentId",
    "bodySha256",
    "collectedAt",
    "historyDeleteBy",
    "origin",
    "processingReceiptId",
    "firstBoundRecordId",
)


def _validate_outbox(
    operation: DeliveryOperation, before: OutboxIntentState | None, after: OutboxIntentState
) -> None:
    """Check one outbox transition; no path records a send without a receipt."""
    if before is None:
        if operation == "intent_enqueued" and after.state != "pending":
            raise ValueError("delivery_outbox_enqueue")
        if operation not in {"intent_enqueued", "delivery_adopted"}:
            raise ValueError("delivery_outbox_operation")
        return
    if any(getattr(before, name) != getattr(after, name) for name in _OUTBOX_IDENTITY):
        raise ValueError("delivery_outbox_identity")
    if before.messageId is None:
        # A removed body can never be dispatched; nothing may claim it.
        raise ValueError("delivery_outbox_message_removed")
    if operation == "send_claimed":
        # D2, or a new D2 after D4: the next attempt, never a recorded intent.
        if (
            before.state == "recorded"
            or after.state != "uncertain"
            or after.attempt != before.attempt + 1
            or after.receipt is not None
            or after.claim is None
            or after.claim == before.claim
        ):
            raise ValueError("delivery_outbox_claim")
    elif operation == "send_recorded":
        # D3: only the attempt that holds the claim records its receipt.
        if (
            before.state != "uncertain"
            or after.state != "recorded"
            or after.attempt != before.attempt
            or after.claim != before.claim
            or after.receipt is None
        ):
            raise ValueError("delivery_outbox_record")
    else:
        raise ValueError("delivery_outbox_operation")
