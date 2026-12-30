"""Keep delivery capture closed, bounded, parent-linked and fail-closed (ticket 48 WP0).

Covers the closed catalogue and transitions, the journal, custodian and
restore-reader registration of the new records (X2), the queue-delta helper,
the capture guards and gaps, and the bounded X1 adoption sweep.
"""

from __future__ import annotations

import base64
import contextlib
import copy
from collections.abc import Iterator
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast
from uuid import NAMESPACE_URL, UUID, uuid1, uuid4, uuid5

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from pydantic import ValidationError
from sqlalchemy import Connection

from mycelial.services.recovery_delivery_change_types import (
    DELIVERY_OPERATIONS,
    MAX_PLAN_BYTES,
    ClaimFacts,
    DeliveryChangePlan,
    InboxReceiptState,
    OutboxIntentState,
    ProcessingFacts,
    QueueFacts,
    SendReceiptFacts,
    delivery_change_key,
    delivery_subject,
    mandatory_rule,
    publisher_digest,
    queue_delta,
    stop_after_gap_key,
)
from mycelial.services.recovery_delivery_changes import (
    MAX_GAPS,
    MAX_PRINCIPAL_GAPS,
    DeliveryCapture,
    DeliveryHead,
    PreparedDelivery,
    _adopted_inbox,
    _adopted_outbox,
    observe_queue,
)
from mycelial.services.recovery_journal import (
    RECEIPT_DOMAIN,
    RECORD_DOMAIN,
    AppendReceipt,
    AuthorityRef,
    DeliveryChangeCapsule,
    DeliveryChangeIntent,
    EntityRef,
    JournalRecord,
    RecordPage,
    SignedRecord,
    TransactionState,
    _record_page,
    authority_completion_hash,
    delivery_change_binding,
    delivery_change_entities,
    delivery_change_transaction_id,
    digest,
    sign,
    unsigned,
)
from mycelial.services.recovery_quota_accounting import QUOTA_CAPTURE
from mycelial.services.settings import ServiceFault

NOW = "2026-11-23T12:00:00Z"
LATER = "2026-11-23T13:00:00Z"
END = "2026-11-24T12:00:00Z"
HASH = "a" * 64


def _id() -> str:
    return str(uuid4())


def _queue(queue: str = "inbox", delta: int = 1, total: int = 3, publisher: int = 1) -> QueueFacts:
    return QueueFacts.model_validate(
        {"queue": queue, "delta": delta, "totalAfter": total, "publisherAfter": publisher}
    )


def _event(**changes: Any) -> InboxReceiptState:
    values: dict[str, Any] = {
        "receiptId": _id(),
        "principalId": _id(),
        "channel": "event",
        "sourceSha256": publisher_digest("orders"),
        "eventSha256": publisher_digest("order-17"),
        "typeSha256": publisher_digest({"name": "order.created", "version": "1"}),
        "bodySha256": "b" * 64,
        "receiptSequence": 7,
        "receivedAt": NOW,
        "historyDeleteBy": END,
        "state": "pending",
        "safety": False,
        "firstBoundRecordId": _id(),
        "quotaChangeId": str(uuid5(NAMESPACE_URL, "quota")),
        "queue": _queue(),
    }
    return InboxReceiptState.model_validate(values | changes)


def _message(kind: str = "work.request", **changes: Any) -> InboxReceiptState:
    stop = kind in {"work.withdraw", "task.cancel"}
    values: dict[str, Any] = {
        "receiptId": _id(),
        "principalId": _id(),
        "channel": "message",
        "senderAgentId": _id(),
        "messageId": _id(),
        "messageKind": kind,
        "bodySha256": "c" * 64,
        "receiptSequence": 8,
        "receivedAt": NOW,
        "historyDeleteBy": END,
        "state": "processed",
        "safety": stop,
        "queue": _queue(delta=0, publisher=0),
    }
    return InboxReceiptState.model_validate(values | changes)


def _processed(before: InboxReceiptState, route: str = "coordinator") -> InboxReceiptState:
    processing: dict[str, Any] = {"route": route}
    if route == "coordinator":
        processing |= {"coordinatorGeneration": 4, "holderId": _id(), "intentIds": []}
    elif route == "expiry":
        processing |= {"expiredBound": "expires_at"}
    return before.model_copy(
        update={
            "state": "processed",
            "processing": ProcessingFacts.model_validate(processing),
            "disposition": "expired_content" if route == "expiry" else None,
            "queue": _queue(delta=-1, total=2, publisher=0),
            "quotaChangeId": None,
        }
    )


def _outbox(**changes: Any) -> OutboxIntentState:
    values: dict[str, Any] = {
        "intentId": _id(),
        "principalId": _id(),
        "messageId": _id(),
        "messageKind": "work.withdraw",
        "recipientAgentId": _id(),
        "bodySha256": "d" * 64,
        "collectedAt": NOW,
        "historyDeleteBy": END,
        "state": "pending",
        "attempt": 0,
        "processingReceiptId": _id(),
        "queue": _queue("outbox"),
    }
    return OutboxIntentState.model_validate(values | changes)


def _claimed(before: OutboxIntentState) -> OutboxIntentState:
    return before.model_copy(
        update={
            "state": "uncertain",
            "attempt": before.attempt + 1,
            "claim": ClaimFacts(coordinatorGeneration=4, holderId=_id(), claimUntil=LATER),
            "queue": _queue("outbox", delta=0),
        }
    )


def _recorded(before: OutboxIntentState) -> OutboxIntentState:
    receipt = SendReceiptFacts(
        receiptId=_id(),
        commandId=cast(str, before.messageId),
        bodySha256=before.bodySha256,
        recordedAt=LATER,
    )
    return before.model_copy(
        update={
            "state": "recorded",
            "receipt": receipt,
            "queue": _queue("outbox", delta=-1, total=2, publisher=0),
        }
    )


def _plan(operation: Any, after: Any, before: Any = None, **changes: Any) -> DeliveryChangePlan:
    family: Any = "inbox" if isinstance(after, InboxReceiptState) else "outbox"
    row = after.receiptId if family == "inbox" else after.intentId
    values: dict[str, Any] = {
        "operation": operation,
        "changeId": str(delivery_change_key(row, operation, 1 if "send" in operation else None)),
        "family": family,
        "subjectId": str(delivery_subject(family, row)),
        "mandatory": mandatory_rule(operation) == "always",
        "before": before,
    }
    if before is not None:
        values["parentHash"] = HASH
    return DeliveryChangePlan.model_validate(values | changes)


# -- Closed catalogue ------------------------------------------------------------


def test_every_operation_maps_to_families_rule_scopes_and_a_frozen_queue_delta() -> None:
    assert set(DELIVERY_OPERATIONS) == {
        "receipt_recorded",
        "message_received",
        "stop_received",
        "inbox_processed",
        "event_ingested",
        "event_expired",
        "intent_enqueued",
        "send_claimed",
        "send_recorded",
        "delivery_adopted",
    }
    # Decision 5: only V3 and P3 are mandatory.
    assert {name for name in DELIVERY_OPERATIONS if mandatory_rule(name) == "always"} == {
        "stop_received",
        "event_expired",
    }
    # Decision 8: each capsule records its own signed delta.
    deltas = {name: queue_delta(name) for name in DELIVERY_OPERATIONS}
    assert deltas == {
        "receipt_recorded": 1,
        "message_received": 0,
        "stop_received": 0,
        "inbox_processed": -1,
        "event_ingested": -1,
        "event_expired": -1,
        "intent_enqueued": 1,
        "send_claimed": 0,
        "send_recorded": -1,
        "delivery_adopted": 0,
    }
    for name, entry in DELIVERY_OPERATIONS.items():
        scopes = entry[4]
        assert list(scopes) == sorted(scopes) and "delivery" in scopes
        # Only adoption may name either family (decision 4).
        assert (len(entry[0]) == 2) == (name == "delivery_adopted")
    assert DELIVERY_OPERATIONS["stop_received"][4] == ("delivery",)
    assert DELIVERY_OPERATIONS["send_claimed"][4] == ("delivery",)


def test_states_reject_bodies_credentials_free_text_status_paths_and_local_clocks() -> None:
    raw = _event().model_dump()
    for name, value in (
        ("body", {"orders": 1}),
        ("payloadRef", {"artifactId": _id()}),
        ("reason", "the publisher said so"),
        ("sourceId", "orders"),  # publisher-chosen text is kept as a digest only
        ("eventId", "order-17"),
        ("dpop", "eyJhbGciOiJFUzI1NiJ9"),
        ("receiptSequence", "7"),
        ("state", "ignored"),
    ):
        with pytest.raises(ValidationError):
            InboxReceiptState.model_validate(raw | {name: value})
    with pytest.raises(ValidationError, match="delivery_clock_requires_utc"):
        InboxReceiptState.model_validate(raw | {"receivedAt": "2026-11-23T13:00:00+01:00"})
    receipt = {"receiptId": _id(), "commandId": _id(), "bodySha256": HASH, "recordedAt": NOW}
    with pytest.raises(ValidationError):
        SendReceiptFacts.model_validate(receipt | {"statusPath": "/v1/agents/x/receipts/y"})
    with pytest.raises(ValidationError):
        OutboxIntentState.model_validate(_outbox().model_dump() | {"messageKind": "work.request"})
    # An event cannot carry a message identity and a message cannot carry digests.
    with pytest.raises(ValidationError, match="delivery_inbox_event_facts"):
        _event(messageId=_id())
    with pytest.raises(ValidationError, match="delivery_inbox_message_facts"):
        _message(sourceSha256=HASH)


def test_publisher_strings_become_stable_digests_only() -> None:
    assert publisher_digest("orders") == publisher_digest("orders")
    assert publisher_digest("orders") != publisher_digest("orders ")
    assert publisher_digest({"version": "1", "name": "n"}) == publisher_digest(
        {"name": "n", "version": "1"}
    )
    state = _event()
    assert "order-17" not in state.model_dump_json() and "orders" not in state.model_dump_json()


def test_subjects_and_change_keys_are_deterministic_v4_identities() -> None:
    receipt = uuid4()
    assert delivery_subject("inbox", receipt) == receipt
    with pytest.raises(ValueError, match="delivery_inbox_subject_version"):
        delivery_subject("inbox", uuid1())
    legacy = uuid5(NAMESPACE_URL, "handler-intent")
    subject = delivery_subject("outbox", legacy)
    assert subject.version == 4 and subject == delivery_subject("outbox", str(legacy))
    assert subject != legacy
    # Decision 17 and 13.
    assert delivery_change_key(receipt, "receipt_recorded") == uuid5(receipt, "receipt_recorded")
    assert delivery_change_key(receipt, "delivery_adopted") == uuid5(receipt, "adopted")
    assert delivery_change_key(receipt, "send_claimed", 2) == uuid5(receipt, "send_claimed:2")
    for operation, attempt in (("send_claimed", None), ("receipt_recorded", 1)):
        with pytest.raises(ValueError, match="delivery_attempt_key"):
            delivery_change_key(receipt, operation, attempt)  # type: ignore[arg-type]
    assert stop_after_gap_key(receipt) not in {
        delivery_change_key(receipt, "stop_received"),
        delivery_change_key(receipt, "delivery_adopted"),
    }


def test_plan_enforces_mandatory_flags_parent_links_subjects_and_size() -> None:
    stop = _message("task.cancel")
    with pytest.raises(ValidationError, match="delivery_mandatory_flag"):
        _plan("stop_received", stop, mandatory=False)
    with pytest.raises(ValidationError, match="delivery_mandatory_flag"):
        _plan("receipt_recorded", _event(), mandatory=True)
    # Decision 6: the stop recorded after a V3 gap is ordinary and names the gap.
    gap = str(delivery_change_key(stop.receiptId, "stop_received"))
    after_gap = _plan(
        "stop_received",
        stop,
        changeId=str(stop_after_gap_key(stop.receiptId)),
        mandatory=False,
        afterGapChangeId=gap,
    )
    assert not after_gap.mandatory
    with pytest.raises(ValidationError, match="delivery_after_gap"):
        _plan("receipt_recorded", _event(), afterGapChangeId=gap)
    with pytest.raises(ValidationError, match="delivery_after_gap"):
        _plan("stop_received", stop, changeId=gap, mandatory=False, afterGapChangeId=gap)
    pending = _event()
    with pytest.raises(ValidationError, match="delivery_parent_required"):
        _plan("inbox_processed", _processed(pending), pending, parentHash=None)
    with pytest.raises(ValidationError, match="delivery_parent_required"):
        _plan("receipt_recorded", pending, parentHash=HASH)
    with pytest.raises(ValidationError, match="delivery_subject_mismatch"):
        _plan("inbox_processed", pending, pending, subjectId=_id())
    with pytest.raises(ValidationError, match="delivery_family"):
        _plan("receipt_recorded", pending, family="outbox")
    with pytest.raises(ValidationError):
        _plan("receipt_recorded", pending, explanation="free text never enters custody")
    assert len(_plan("receipt_recorded", pending).model_dump_json()) < MAX_PLAN_BYTES


# -- Closed transitions ------------------------------------------------------------


def test_receipts_record_their_channel_state_and_queue_delta() -> None:
    event = _event()
    _plan("receipt_recorded", event).validate_completion(event)
    with pytest.raises(ValueError, match="delivery_queue_delta"):
        _plan("receipt_recorded", event).validate_completion(
            event.model_copy(update={"queue": _queue(delta=0)})
        )
    request = _message("work.request")
    _plan("message_received", request).validate_completion(request)
    with pytest.raises(ValueError, match="delivery_receipt_facts"):
        _plan("message_received", request).validate_completion(
            request.model_copy(update={"messageKind": "work.withdraw"})
        )
    stop = _message("work.withdraw")
    assert stop.safety
    _plan("stop_received", stop).validate_completion(stop)
    with pytest.raises(ValidationError, match="delivery_inbox_safety"):
        _message("work.request", safety=True)
    with pytest.raises(ValidationError, match="delivery_queue_reservation"):
        _queue(delta=1, publisher=0)


def test_processing_releases_one_slot_through_its_frozen_route() -> None:
    pending = _event()
    processed = _processed(pending)
    _plan("inbox_processed", processed, pending).validate_completion(processed)
    ingested = _processed(pending, "ingest")
    _plan("event_ingested", ingested, pending).validate_completion(ingested)
    expired = _processed(pending, "expiry")
    plan = _plan("event_expired", expired, pending)
    assert plan.mandatory
    plan.validate_completion(expired)
    for operation, wrong in (
        ("inbox_processed", ingested),
        ("event_ingested", expired),
        ("event_expired", expired.model_copy(update={"disposition": None})),
        ("inbox_processed", processed.model_copy(update={"receiptSequence": 9})),
        ("inbox_processed", processed.model_copy(update={"receivedAt": LATER})),
    ):
        with pytest.raises(ValueError, match="delivery_inbox"):
            _plan(operation, wrong, pending).validate_completion(wrong)
    # A processed receipt is never processed again.
    with pytest.raises(ValueError, match="delivery_inbox_processing"):
        _plan("inbox_processed", processed, processed).validate_completion(processed)
    with pytest.raises(ValidationError, match="delivery_processing_coordinator"):
        ProcessingFacts.model_validate({"route": "coordinator", "goalIds": [_id()]})
    with pytest.raises(ValidationError, match="delivery_processing_ids"):
        identity = _id()
        ProcessingFacts.model_validate({"route": "ingest", "goalIds": [identity, identity]})
    with pytest.raises(ValidationError):
        ProcessingFacts.model_validate(
            {"route": "ingest", "goalIds": sorted(_id() for _ in range(65))}
        )


def test_only_a_validated_receipt_records_a_send_and_no_path_refunds() -> None:
    pending = _outbox()
    _plan("intent_enqueued", pending).validate_completion(pending)
    claimed = _claimed(pending)
    _plan("send_claimed", claimed, pending).validate_completion(claimed)
    recorded = _recorded(claimed)
    _plan("send_recorded", recorded, claimed).validate_completion(recorded)
    # D4: a new claim is the next attempt and still holds the slot.
    retry = _claimed(claimed)
    _plan("send_claimed", retry, claimed).validate_completion(retry)
    with pytest.raises(ValueError, match="delivery_queue_delta"):
        _plan("send_claimed", retry, claimed).validate_completion(
            retry.model_copy(update={"queue": _queue("outbox", delta=-1, total=2, publisher=0)})
        )
    with pytest.raises(ValueError, match="delivery_outbox_claim"):
        _plan("send_claimed", claimed, pending).validate_completion(
            claimed.model_copy(update={"attempt": 3})
        )
    # Recording needs the holding attempt and its claim, never a fresh one.
    with pytest.raises(ValueError, match="delivery_outbox_record"):
        _plan("send_recorded", recorded, claimed).validate_completion(
            recorded.model_copy(update={"attempt": 2})
        )
    with pytest.raises(ValueError, match="delivery_outbox_record"):
        _plan("send_recorded", _recorded(_claimed(pending)), pending).validate_completion(
            _recorded(_claimed(pending))
        )
    with pytest.raises(ValidationError, match="delivery_outbox_receipt"):
        OutboxIntentState.model_validate(recorded.model_dump() | {"receipt": None})
    with pytest.raises(ValidationError, match="delivery_outbox_receipt_binding"):
        wrong = recorded.receipt.model_copy(update={"commandId": _id()})  # type: ignore[union-attr]
        OutboxIntentState.model_validate(recorded.model_dump() | {"receipt": wrong.model_dump()})
    with pytest.raises(ValueError, match="delivery_outbox_claim"):
        _plan("send_claimed", _claimed(recorded), recorded).validate_completion(_claimed(recorded))


def test_adoption_records_current_facts_without_original_custody() -> None:
    legacy = _event(origin="pre_enrollment", queue=_queue(delta=0))
    _plan("delivery_adopted", legacy).validate_completion(legacy)
    with pytest.raises(ValueError, match="delivery_origin"):
        _plan("delivery_adopted", legacy).validate_completion(
            legacy.model_copy(update={"origin": "captured"})
        )
    fresh = _event()
    with pytest.raises(ValueError, match="delivery_origin"):
        _plan("receipt_recorded", fresh).validate_completion(
            fresh.model_copy(update={"origin": "pre_enrollment"})
        )
    # A removed body leaves unknown facts unknown; captured states need them.
    removed = _message(messageKind=None, safety=None, origin="pre_enrollment")
    _plan("delivery_adopted", removed).validate_completion(removed)
    with pytest.raises(ValidationError, match="delivery_inbox_captured_facts"):
        _message(messageKind=None, safety=None)
    gone = _outbox(
        origin="pre_enrollment",
        messageId=None,
        messageKind=None,
        recipientAgentId=None,
        queue=_queue("outbox", delta=0),
    )
    _plan("delivery_adopted", gone).validate_completion(gone)
    # Later changes of an adopted row keep its origin; an adopted pending event
    # is processed only through its own published adoption head.
    processed = _processed(legacy)
    _plan("inbox_processed", processed, legacy).validate_completion(processed)
    with pytest.raises(ValueError, match="delivery_inbox_identity"):
        _plan("inbox_processed", processed, legacy).validate_completion(
            processed.model_copy(update={"origin": "captured"})
        )
    # An intent whose message is gone can never be claimed for dispatch.
    with pytest.raises(ValueError, match="delivery_outbox_message_removed"):
        _plan("send_claimed", _claimed(gone), gone).validate_completion(_claimed(gone))


# -- Journal, custodian and restore registration (X2) --------------------------------

AUTHORITY = AuthorityRef(kind="agent", id=str(uuid4()))
STREAM, SERVICE, PRODUCER_KEY = str(uuid4()), str(uuid4()), "producer-1"


def _intent(plan: DeliveryChangePlan, service: str = SERVICE) -> DeliveryChangeIntent:
    return DeliveryChangeIntent(
        transactionId=delivery_change_transaction_id(
            AUTHORITY, STREAM, 1, service, PRODUCER_KEY, plan.changeId
        ),
        bindingSha256=delivery_change_binding(plan),
        scopes=plan.scopes,
        entities=delivery_change_entities(plan),
        plan=plan,
    )


@dataclass
class _Chain:
    key: Ed25519PrivateKey = field(default_factory=Ed25519PrivateKey.generate)
    records: list[tuple[SignedRecord, AppendReceipt]] = field(default_factory=list)
    service: str = SERVICE

    @property
    def public(self) -> str:
        return base64.b64encode(self.key.public_key().public_bytes_raw()).decode("ascii")

    def append(self, data: Any, *, phase: str, authority: AuthorityRef = AUTHORITY) -> SignedRecord:
        previous = self.records[-1][0].recordHash if self.records else "0" * 64
        record = JournalRecord(
            authorityRef=authority,
            streamId=STREAM,
            epoch=1,
            sequence=len(self.records) + 1,
            previousHash=previous,
            keyId="record-1",
            transactionId=data.transactionId
            if phase == "intent"
            else cast(str, self.records[-1][0].record.transactionId),
            producerServiceId=self.service,
            producerKeyId=PRODUCER_KEY,
            phase=cast(Any, phase),
            scopes=cast(Any, data.plan.scopes),
            entities=delivery_change_entities(data.plan),
            bindingSha256=delivery_change_binding(data.plan),
            data=data,
        )
        signed = SignedRecord(
            record=record,
            signature=sign(self.key, RECORD_DOMAIN, record),
            recordHash=digest(RECORD_DOMAIN, record),
        )
        receipt = AppendReceipt(
            authorityRef=authority,
            streamId=STREAM,
            epoch=1,
            transactionId=cast(str, record.transactionId),
            phase=cast(Any, phase),
            sequence=record.sequence,
            recordHash=signed.recordHash,
            bindingSha256=record.bindingSha256,
            completionSha256=authority_completion_hash(data),
            keyId="record-1",
        )
        receipt = receipt.model_copy(
            update={"signature": sign(self.key, RECEIPT_DOMAIN, unsigned(receipt))}
        )
        self.records.append((signed, receipt))
        return signed

    def change(self, plan: DeliveryChangePlan, after: Any) -> SignedRecord:
        """Append one intent and its committed capsule; return the terminal."""
        intent = self.append(_intent(plan, self.service), phase="intent")
        return self.append(
            DeliveryChangeCapsule(intentHash=intent.recordHash, plan=plan, after=after),
            phase="commit",
        )


def _event_chain() -> tuple[_Chain, InboxReceiptState, SignedRecord]:
    event = _event()
    chain = _Chain()
    return chain, event, chain.change(_plan("receipt_recorded", event), event)


def test_journal_records_pin_delivery_owner_transaction_scope_and_entity() -> None:
    chain, event, terminal = _event_chain()
    assert terminal.record.entities == [EntityRef(family="inbox", id=event.receiptId)]
    assert terminal.record.scopes == ["accounting", "delivery"]
    assert authority_completion_hash(terminal.record.data) is not None
    plan = _plan("receipt_recorded", event)
    network = AuthorityRef(kind="network", id=AUTHORITY.id)
    with pytest.raises(ValidationError, match="journal_invalid_delivery_transaction"):
        _Chain().append(_intent(plan), phase="intent", authority=network)
    foreign = DeliveryChangeIntent.model_validate(
        _intent(plan).model_dump() | {"transactionId": str(uuid4())}
    )
    with pytest.raises(ValidationError, match="journal_invalid_delivery_transaction"):
        _Chain().append(foreign, phase="intent")
    with pytest.raises(ValidationError, match="journal_invalid_delivery_intent"):
        DeliveryChangeIntent.model_validate(_intent(plan).model_dump() | {"scopes": ["delivery"]})
    with pytest.raises(ValidationError, match="journal_invalid_delivery_intent"):
        DeliveryChangeIntent.model_validate(
            _intent(plan).model_dump()
            | {"entities": [EntityRef(family="outbox", id=plan.subjectId).model_dump()]}
        )


def test_transaction_state_binds_the_retained_delivery_plan() -> None:
    event = _event()
    plan = _plan("receipt_recorded", event)
    receipt = AppendReceipt(
        authorityRef=AUTHORITY,
        streamId=STREAM,
        epoch=1,
        transactionId=delivery_change_transaction_id(
            AUTHORITY, STREAM, 1, SERVICE, PRODUCER_KEY, plan.changeId
        ),
        phase="intent",
        sequence=1,
        recordHash="f" * 64,
        bindingSha256=delivery_change_binding(plan),
        keyId="record-1",
    )
    TransactionState(
        state="pending", intentReceipt=receipt, terminalReceipt=None, deliveryPlan=plan
    )
    other = _plan("receipt_recorded", _event())
    with pytest.raises(ValidationError, match="journal_invalid_delivery_intent"):
        TransactionState(
            state="pending", intentReceipt=receipt, terminalReceipt=None, deliveryPlan=other
        )


def test_reader_accepts_agent_delivery_records_and_refuses_network_streams() -> None:
    chain, _, _ = _event_chain()
    signed = [record for record, _ in chain.records]

    def check(authority: AuthorityRef) -> None:
        profile = SimpleNamespace(
            authorityRef=authority,
            streamId=STREAM,
            epoch=1,
            identity_epoch=1,
            minimumHeadSequence=0,
            minimumHeadHash="0" * 64,
            recordKeys=[SimpleNamespace(keyId="record-1", publicKey=chain.public)],
        )
        request = SimpleNamespace(operation="records", afterSequence=0, limit=64)
        page = RecordPage.model_construct(
            authorityRef=authority,
            streamId=STREAM,
            epoch=1,
            afterSequence=0,
            previousHash="0" * 64,
            headSequence=len(signed),
            headHash=signed[-1].recordHash,
            records=signed,
        )
        _record_page(profile, request, page)  # type: ignore[arg-type]

    check(AUTHORITY)
    with pytest.raises(ServiceFault, match="journal_identity_mismatch"):
        check(AuthorityRef(kind="network", id=AUTHORITY.id))


def test_restore_pairs_delivery_intents_only_with_delivery_capsules() -> None:
    from mycelial.services.restore_journal import _terminal

    chain, _, terminal = _event_chain()
    _terminal(chain.records[0][0], terminal)
    _, _, other = _event_chain()
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _terminal(chain.records[0][0], other)
    intent = chain.records[0][0]
    foreign = SignedRecord.model_construct(
        record=intent.record.model_copy(update={"data": SimpleNamespace(kind="other")}),
        signature=intent.signature,
        recordHash=intent.recordHash,
    )
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _terminal(foreign, terminal)


def test_restore_reader_authenticates_the_parent_link() -> None:
    from mycelial.services.restore_journal import _delivery_parent

    chain, event, root = _event_chain()
    processed = _processed(event)
    child = _plan("inbox_processed", processed, event, parentHash=root.recordHash)
    terminal = chain.change(child, processed)
    committed = {root.recordHash: root}
    _delivery_parent(terminal.record, committed)
    _delivery_parent(chain.records[2][0].record, committed)
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _delivery_parent(terminal.record, {})
    stale = _plan(
        "inbox_processed",
        processed,
        event.model_copy(update={"receiptSequence": 8}),
        parentHash=root.recordHash,
    )
    record = SimpleNamespace(
        data=_intent(stale), producerServiceId=SERVICE, producerKeyId=PRODUCER_KEY
    )
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _delivery_parent(cast(Any, record), committed)
    foreign = SimpleNamespace(
        data=_intent(child), producerServiceId=str(uuid4()), producerKeyId=PRODUCER_KEY
    )
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _delivery_parent(cast(Any, foreign), committed)


def _custodian_replay(chain: _Chain) -> Any:
    from mycelial.services.recovery_journal_custodian import (
        JournalCustodian,
        _Anchor,
        _Ledger,
    )
    from mycelial.services.recovery_journal_ledger import StoredEntry

    custodian = object.__new__(JournalCustodian)
    registration = SimpleNamespace(
        authorityRef=AUTHORITY,
        streamId=STREAM,
        activeEpoch=1,
        recordKeys=[SimpleNamespace(keyId="record-1", publicKey=chain.public)],
    )
    anchor = _Anchor(streamId=STREAM, epoch=1, headSequence=0, headHash="0" * 64)
    ledger = _Ledger(cast(Any, registration), anchor)
    for signed, receipt in chain.records:
        entry = StoredEntry(signed=signed, receipt=receipt)
        custodian._verify_entry(ledger, entry)
        custodian._remember(ledger, entry)
    return ledger


def test_custodian_authenticates_each_parent_and_grants_no_coverage() -> None:
    chain, event, root = _event_chain()
    processed = _processed(event)
    chain.change(_plan("inbox_processed", processed, event, parentHash=root.recordHash), processed)
    ledger = _custodian_replay(chain)
    # Delivery custody never grants coverage; only the plan's own scopes are recorded.
    assert ledger.scopes == {"accounting", "delivery"}
    assert ledger.transactions.open() == []


@pytest.mark.parametrize("forged", ["missing", "foreign_row", "stale_before", "foreign_producer"])
def test_custodian_refuses_a_forged_or_foreign_parent(forged: str) -> None:
    chain, event, root = _event_chain()
    other = _event()
    other_root = chain.change(_plan("receipt_recorded", other), other)
    before, parent = event, root.recordHash
    if forged == "missing":
        parent = "7" * 64
    elif forged == "foreign_row":
        parent = other_root.recordHash
    elif forged == "stale_before":
        before = event.model_copy(update={"receiptSequence": 99})
    else:
        chain.service = str(uuid4())
    processed = _processed(before)
    plan = _plan("inbox_processed", processed, before, parentHash=parent)
    chain.append(_intent(plan, chain.service), phase="intent")
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        _custodian_replay(chain)


def _replay(states: list[Any], rows: list[tuple[str, dict[str, Any]]]) -> list[Any]:
    """Replay the states in their source order, with the terminals in the other order."""
    from types import SimpleNamespace
    from typing import cast

    from mycelial.services.recovery_journal import DeliveryChangeCapsule
    from mycelial.services.restore_delivery_projection import DeliveryReplay
    from mycelial.services.restore_records import validate_control_record
    from mycelial.services.restore_replay import RecoverySnapshot

    def record(phase: str, index: int) -> Any:
        data = DeliveryChangeCapsule.model_construct(after=states[index])
        fields = {"sequence": index, "phase": phase, "data": data, "transactionId": str(index)}
        return SimpleNamespace(record=SimpleNamespace(**fields))

    order = range(len(states))
    commits = [record("commit", index) for index in reversed(order)]
    journal = SimpleNamespace(records=[record("intent", index) for index in order] + commits)
    baseline = SimpleNamespace(iter_records=lambda: iter(copy.deepcopy(rows)))
    snapshot = SimpleNamespace(
        suffix=commits, journal=journal, baseline=SimpleNamespace(baseline=baseline)
    )
    replay = DeliveryReplay(cast(RecoverySnapshot, snapshot))
    result = [(family, replay.project(family, copy.deepcopy(row))) for family, row in rows]
    result.extend(replay.additions())
    for family, row in result:
        validate_control_record(family, row)
    return result


_USAGE = ("delivery_usage", {"singleton": True, "inbox": 2, "outbox": 1, "receipt_sequence": 3})


def test_a_restored_receipt_stays_processed_and_keeps_its_place() -> None:
    event = _event()
    waiting = _replay([event], [_USAGE])
    found = dict(waiting)
    assert found["inbox"]["state"] == "pending"
    assert (found["delivery_usage"]["inbox"], found["delivery_usage"]["outbox"]) == (3, 1)
    assert found["delivery_usage"]["receipt_sequence"] == event.receiptSequence
    assert found["delivery_publishers"]["inbox"] == 1
    done = _processed(event)
    rows = _replay([event, done], [_USAGE])
    assert dict(rows)["inbox"]["state"] == "processed"
    assert dict(rows)["delivery_usage"]["inbox"] == 2
    assert dict(_replay([event], rows))["inbox"]["state"] == "processed"
    # A place that the baseline held is not released by the replay.
    held = dict(_replay([done], waiting))
    assert (held["inbox"]["state"], held["delivery_usage"]["inbox"]) == ("processed", 3)
    wrong = event.model_copy(update={"bodySha256": "9" * 64})
    with pytest.raises(ServiceFault, match="^restore_projection_conflict$"):
        _replay([wrong], rows)


def test_a_restored_send_without_a_receipt_stays_uncertain() -> None:
    intent = _outbox()
    claimed = _claimed(intent)
    rows = _replay([intent, claimed], [_USAGE])
    assert dict(rows)["outbox"]["state"] == "uncertain"
    assert dict(rows)["outbox"]["attempt_generation"] == 1
    assert dict(rows)["delivery_usage"]["outbox"] == 2
    assert dict(_replay([intent], rows))["outbox"]["state"] == "uncertain"
    recorded = dict(_replay([_recorded(claimed)], rows))["outbox"]
    assert recorded["state"] == "recorded" and recorded["receipt"]["commandId"] == intent.messageId


# -- Queue-delta helper ------------------------------------------------------------


@dataclass
class _Rows:
    value: Any

    def scalar_one(self) -> Any:
        return self.value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def one(self) -> Any:
        return self.value

    def one_or_none(self) -> Any:
        return self.value

    def mappings(self) -> _Rows:
        return self

    def scalars(self) -> _Rows:
        return self

    def all(self) -> Any:
        return self.value


@dataclass
class _Connection:
    """Answer each statement by the first matching SQL fragment; record everything."""

    answers: list[tuple[str, Any]] = field(default_factory=list)
    statements: list[tuple[str, dict[str, Any] | None]] = field(default_factory=list)
    info: dict[str, Any] = field(default_factory=dict)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Rows:
        sql = str(statement)
        self.statements.append((sql, parameters))
        for needle, value in self.answers:
            if needle in sql:
                return _Rows(value)
        return _Rows(0)

    def begin_nested(self) -> contextlib.AbstractContextManager[None]:
        return contextlib.nullcontext()


def test_queue_helper_observes_counters_under_the_owner_lock() -> None:
    principal = uuid4()
    connection = _Connection([("delivery_usage", 12), ("delivery_publishers", 3)])
    facts = observe_queue(cast(Connection, connection), principal, "outbox", 1)
    assert facts == QueueFacts(queue="outbox", delta=1, totalAfter=12, publisherAfter=3)
    assert "outbox FROM control.delivery_usage" in connection.statements[0][0]
    assert connection.statements[1][1] == {"principal": principal}
    # A safety receipt reserved nothing: no publisher row reads as zero.
    idle = _Connection([("delivery_usage", 0), ("delivery_publishers", None)])
    assert observe_queue(cast(Connection, idle), principal, "inbox", 0).publisherAfter == 0
    # A reservation that observed no held slot is inconsistent and refused.
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        observe_queue(cast(Connection, idle), principal, "inbox", 1)
    with pytest.raises(KeyError):
        observe_queue(cast(Connection, idle), principal, "inbox; DROP", 0)  # type: ignore[arg-type]


# -- Capture: inactive, unavailable custody, guards and gaps -------------------------


def _capture(profile: str | None, kind: str = "agent") -> DeliveryCapture:
    settings = SimpleNamespace(kind=kind, recovery_journal_profile=profile, instance_id=_id())
    return DeliveryCapture(cast(Any, SimpleNamespace(settings=settings)))


def test_capture_is_inactive_without_profile_enrollment_or_gap_and_for_networks() -> None:
    connection = _Connection()
    assert _capture(None).active(cast(Connection, connection)) is False
    assert "recovery_delivery_enrollment" in connection.statements[0][0]
    assert "recovery_delivery_gaps" in connection.statements[0][0]
    assert _capture("/missing.json", kind="network").active(cast(Connection, connection)) is False
    event = _event()
    inactive = _capture(None)
    key = delivery_change_key(event.receiptId, "receipt_recorded")
    assert (
        inactive.prepare(
            cast(Connection, connection), "receipt_recorded", UUID(event.receiptId), key, None
        )
        is None
    )
    assert inactive.require_published(cast(Connection, connection), "inbox", uuid4()) is None


def test_unavailable_custody_refuses_ordinary_changes_and_gaps_mandatory_ones() -> None:
    connection = _Connection([("recovery_delivery_gaps", 0)])
    capture = _capture("/nonexistent/delivery-profile.json")
    event = _event()
    with pytest.raises(ServiceFault):
        capture.prepare(
            cast(Connection, connection),
            "receipt_recorded",
            UUID(event.receiptId),
            delivery_change_key(event.receiptId, "receipt_recorded"),
            None,
        )
    stop = _message("task.cancel")
    row, key = UUID(stop.receiptId), delivery_change_key(stop.receiptId, "stop_received")
    prepared = capture.prepare(cast(Connection, connection), "stop_received", row, key, None)
    assert isinstance(prepared, PreparedDelivery)
    assert prepared.mandatory and prepared.receipt is None and prepared.key == key
    connection.statements.clear()
    capture.save(cast(Connection, connection), prepared, stop)
    assert len(connection.statements) == 1
    sql, parameters = connection.statements[0]
    assert "INSERT INTO control.recovery_delivery_gaps" in sql
    assert parameters == {
        "family": "inbox",
        "subject": row,
        "row": row,
        "change": key,
        "principal": None,
    }
    # A gap never hides a result that is not the prepared restriction.
    connection.statements.clear()
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        capture.save(
            cast(Connection, connection), prepared, stop.model_copy(update={"queue": _queue()})
        )
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        capture.save(cast(Connection, connection), prepared, _message("task.cancel"))
    assert connection.statements == []


@pytest.mark.parametrize(("principal_gaps", "all_gaps"), [(MAX_PRINCIPAL_GAPS, 0), (0, MAX_GAPS)])
def test_unknown_row_gaps_are_bounded_per_principal_and_globally(
    principal_gaps: int, all_gaps: int
) -> None:
    connection = _Connection([("count(*) FILTER", (principal_gaps, all_gaps))])
    capture = _capture("/nonexistent/delivery-profile.json")
    stop = _message("work.withdraw")
    prepared = capture.prepare(
        cast(Connection, connection),
        "stop_received",
        UUID(stop.receiptId),
        delivery_change_key(stop.receiptId, "stop_received"),
        None,
    )
    principal = uuid4()
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$") as refused:
        capture.save(cast(Connection, connection), prepared, stop, gap_principal=principal)
    assert refused.value.status == 429
    assert not any("INSERT" in sql for sql, _ in connection.statements)
    # Under both bounds the gap names its principal.
    admitted = _Connection([("count(*) FILTER", (MAX_PRINCIPAL_GAPS - 1, MAX_GAPS - 1))])
    capture.save(cast(Connection, admitted), prepared, stop, gap_principal=principal)
    assert admitted.statements[-1][1]["principal"] == principal  # type: ignore[index]


class _QuotaTransaction:
    """Model ticket 44's first-wins storage change of one owning transaction.

    Like ``QuotaCaptureTransaction``, the first bound owner is kept and the
    storage change exists from the first storage charge; without an owner
    a charge reserves nothing.
    """

    def __init__(self) -> None:
        self.instance = uuid4()
        self.owner: Any = None
        self.change: UUID | None = None
        self.charges: list[tuple[str, int, bool]] = []

    def bind(self, owner: Any) -> None:
        if self.owner is None and self.change is None:
            self.owner = owner

    def prepare(
        self,
        connection: Any,
        kind: str,
        subject: Any,
        control: int,
        payload: int,
        limits: Any,
        *,
        safety: bool = False,
    ) -> None:
        self.charges.append((kind, control, safety))
        if kind == "storage" and self.change is None and self.owner is not None:
            self.change = uuid5(self.owner.operation, "storage")

    def storage_change_id(self) -> UUID | None:
        return self.change


@dataclass(frozen=True)
class _IntentReceipt:
    """The intent receipt fields ``save`` reads."""

    transactionId: str
    recordHash: str = HASH
    bindingSha256: str = HASH

    def model_dump_json(self) -> str:
        return "{}"


def _resolved(plan: DeliveryChangePlan, row: str) -> PreparedDelivery:
    receipt = _IntentReceipt(transactionId=_id())
    profile = SimpleNamespace(digest=HASH)
    return PreparedDelivery(plan, cast(Any, profile), cast(Any, receipt), plan.mandatory, UUID(row))


def _saved_capsule(connection: _Connection) -> DeliveryChangeCapsule:
    inserts = [
        parameters
        for sql, parameters in connection.statements
        if "INSERT INTO control.recovery_delivery_changes" in sql
    ]
    assert len(inserts) == 1 and inserts[0] is not None
    return DeliveryChangeCapsule.model_validate_json(inserts[0]["capsule"])


def _delivery_cases() -> list[tuple[str, Any, Any, str]]:
    """Return D2, D3, P1 and P3 shaped (operation, before, after, row) cases."""
    pending = _outbox()
    claimed = _claimed(pending)
    event = _event()
    return [
        ("send_claimed", pending, claimed, pending.intentId),
        ("send_recorded", claimed, _recorded(claimed), pending.intentId),
        ("inbox_processed", event, _processed(event), event.receiptId),
        ("event_expired", event, _processed(event, "expiry"), event.receiptId),
    ]


@pytest.mark.parametrize("case", range(4), ids=["D2", "D3", "P1", "P3"])
def test_every_relay_names_the_storage_change_its_transaction_commits(case: int) -> None:
    """R-2 (decision 40): with accounting enrolled the relay charge commits a change.

    The states are built with ``quotaChangeId: None`` (D2, D3 and P3 charge
    nothing before the relay; P1 here charged nothing either). ``save``
    charges ``RELAY_BYTES`` under the bound owner (the delivery intent), which
    creates the transaction's ticket 44 storage change, and the capsule names
    exactly that change.
    """
    operation, before, after, row = _delivery_cases()[case]
    plan = _plan(operation, after, before)
    prepared = _resolved(plan, row)
    quota = _QuotaTransaction()
    connection = _Connection(info={QUOTA_CAPTURE: quota})
    _capture("/profile.json").save(cast(Connection, connection), prepared, after)
    assert quota.charges == [("storage", 32_768, plan.mandatory)]
    assert quota.owner.operation == UUID(cast(Any, prepared.receipt).transactionId)
    capsule = _saved_capsule(connection)
    assert quota.change is not None and capsule.after.quotaChangeId == str(quota.change)
    assert capsule.after == after.model_copy(update={"quotaChangeId": str(quota.change)})


def test_a_named_storage_change_must_be_the_transactions_own() -> None:
    """A state naming its owner's change keeps it; a foreign change is refused."""
    operation, before, after, row = _delivery_cases()[0]
    plan = _plan(operation, after, before)
    # The owner bound earlier (a ticket 44 Q1 owner) keeps the change: first wins.
    quota = _QuotaTransaction()
    quota.bind(SimpleNamespace(operation=uuid4()))
    connection = _Connection(info={QUOTA_CAPTURE: quota})
    quota.prepare(connection, "storage", quota.instance, 1, 0, None)
    named = after.model_copy(update={"quotaChangeId": str(quota.change)})
    _capture("/profile.json").save(cast(Connection, connection), _resolved(plan, row), named)
    assert _saved_capsule(connection).after == named
    foreign = _Connection(info={QUOTA_CAPTURE: _QuotaTransaction()})
    wrong = after.model_copy(update={"quotaChangeId": _id()})
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        _capture("/profile.json").save(cast(Connection, foreign), _resolved(plan, row), wrong)
    # The charge and its ledger row roll back with the owner; no relay was written.
    assert not any("recovery_delivery_changes(" in sql for sql, _ in foreign.statements)


def test_without_accounting_the_relay_names_no_storage_change() -> None:
    operation, before, after, row = _delivery_cases()[1]
    connection = _Connection()
    plan = _plan(operation, after, before)
    _capture("/profile.json").save(cast(Connection, connection), _resolved(plan, row), after)
    assert _saved_capsule(connection).after.quotaChangeId is None


def _guarded(
    capture: DeliveryCapture, latest: Any, relay: Any, *, closed: bool = False
) -> DeliveryCapture:
    vars(capture).update(
        closed=lambda connection, family, row: closed,
        _profile=lambda connection, enroll=False: SimpleNamespace(),
        _latest_row=lambda connection, family, row: latest,
        _validate_relay=lambda row, profile: relay,
    )
    return capture


def _relay(after: Any, *, published: bool = True, after_gap: str | None = None) -> Any:
    plan = SimpleNamespace(afterGapChangeId=after_gap)
    terminal = SimpleNamespace(recordHash="e" * 64) if published else None
    return SimpleNamespace(capsule=SimpleNamespace(plan=plan, after=after), terminal=terminal)


def test_dependent_use_requires_the_published_terminal_and_refuses_unadopted_rows() -> None:
    event = _event()
    row = UUID(event.receiptId)
    # X1: an existing row without any relay (an unadopted legacy row) is denied.
    clean = _Connection([("SELECT (SELECT first_change_id", (None, False))])
    capture = _guarded(_capture("/profile.json"), None, None)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        capture.require_published(cast(Connection, clean), "inbox", row)
    published = _guarded(_capture("/profile.json"), {}, _relay(event))
    assert published.require_published(cast(Connection, clean), "inbox", row) == DeliveryHead(
        event, "e" * 64
    )
    assert published.latest_state(cast(Connection, clean), "inbox", row) == event
    unpublished = _guarded(_capture("/profile.json"), {}, _relay(event, published=False))
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        unpublished.require_published(cast(Connection, clean), "inbox", row)
    pending = _Connection([("SELECT (SELECT first_change_id", (None, True))])
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        published.require_published(cast(Connection, pending), "inbox", row)
    # A sticky gap denies, except the V3 gap a later published stop names.
    gap = uuid4()
    gapped = _Connection([("SELECT (SELECT first_change_id", (gap, False))])
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        published.require_published(cast(Connection, gapped), "inbox", row)
    stop = _message("work.withdraw")
    covered = _guarded(_capture("/profile.json"), {}, _relay(stop, after_gap=str(gap)))
    assert covered.require_published(cast(Connection, gapped), "inbox", row) is not None


def test_a_reclaimed_row_is_still_proved_but_never_extended() -> None:
    """Ticket 62: a tombstone answers dependent reads and refuses every new change."""
    row = uuid4()
    clean = _Connection([("SELECT (SELECT first_change_id", (None, False))])
    capture = _guarded(_capture("/profile.json"), None, None, closed=True)
    assert capture.require_published(cast(Connection, clean), "inbox", row) is None
    # ``head`` must not return None here: a caller reads that as inactive capture.
    for extend in (capture.head, capture.latest_state):
        with pytest.raises(ServiceFault, match="^journal_conflict$"):
            extend(cast(Connection, clean), "inbox", row)
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        capture.prepare(cast(Connection, clean), "receipt_recorded", row, uuid4(), None)
    # A gap still denies: such a row is never closed.
    gapped = _Connection([("SELECT (SELECT first_change_id", (uuid4(), False))])
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        capture.require_published(cast(Connection, gapped), "inbox", row)
    assert _capture(None).head(cast(Connection, _Connection()), "inbox", row) is None


@pytest.mark.parametrize(
    ("operation", "mandatory", "agent", "charged"),
    [
        ("receipt_recorded", False, True, True),
        ("message_received", False, True, True),
        ("message_received", False, False, False),
        ("inbox_processed", False, True, False),
        ("event_ingested", False, True, False),
        ("intent_enqueued", False, True, False),
        ("stop_received", True, True, False),
    ],
)
def test_only_an_admitted_receipt_charges_its_sending_agent(
    operation: str, mandatory: bool, agent: bool, charged: bool
) -> None:
    """A peer at its limit must not stop this agent from finishing the peer's events."""
    principal = uuid4()
    connection = _Connection([("kind='agent'", principal if agent else None)])
    prepared = SimpleNamespace(mandatory=mandatory, plan=SimpleNamespace(operation=operation))
    after = SimpleNamespace(principalId=str(principal))
    peer = DeliveryCapture._peer(
        cast(Connection, connection), cast(Any, prepared), cast(Any, after)
    )
    assert peer == (principal if charged else None)


def test_ordinary_changes_must_extend_the_published_head() -> None:
    event = _event()
    processed = _processed(event)
    capture = _capture("/nonexistent/delivery-profile.json")
    vars(capture)["require_published"] = lambda connection, family, row, **_: DeliveryHead(
        event, "1" * 64
    )
    connection = _Connection()
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        capture.prepare(
            cast(Connection, connection),
            "inbox_processed",
            UUID(event.receiptId),
            delivery_change_key(event.receiptId, "inbox_processed"),
            event,
            parent_hash="2" * 64,
        )
    stale = event.model_copy(update={"receiptSequence": 99})
    with pytest.raises(ServiceFault, match="^journal_conflict$"):
        capture.prepare(
            cast(Connection, connection),
            "inbox_processed",
            UUID(event.receiptId),
            delivery_change_key(event.receiptId, "inbox_processed"),
            stale,
            parent_hash="1" * 64,
        )
    del processed
    # The after-gap stop is allowed only on a gapped row without any relay.
    stop = _message("task.cancel")
    gap = delivery_change_key(stop.receiptId, "stop_received")
    for answer in ((None, False), (str(uuid4()), False), (str(gap), True)):
        state = _Connection([("SELECT (SELECT first_change_id::text", answer)])
        with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
            capture.prepare(
                cast(Connection, state),
                "stop_received",
                UUID(stop.receiptId),
                stop_after_gap_key(stop.receiptId),
                None,
                after_gap=gap,
            )


# -- X1 adoption ---------------------------------------------------------------------


def test_adopted_inbox_rows_keep_digests_and_closed_facts_only() -> None:
    receipt, principal = uuid4(), uuid4()
    facts = {
        "receipt_id": receipt,
        "principal_id": principal,
        "channel": "event",
        "source_id": "orders",
        "external_id": "order-17",
        "body_sha256": HASH,
        "sequence": 4,
        "state": "pending",
        "disposition": None,
        "history_delete_by": None,
        "received_at": NOW,
        "type_ref": {"name": "order.created", "version": "1"},
        "message_kind": None,
    }
    connection = _Connection(
        [("FROM control.inbox i", facts), ("delivery_usage", 5), ("delivery_publishers", 2)]
    )
    state = _adopted_inbox(cast(Connection, connection), receipt, lock=True)
    assert state is not None and state.origin == "pre_enrollment" and state.state == "pending"
    assert state.sourceSha256 == publisher_digest("orders")
    assert state.typeSha256 == publisher_digest(facts["type_ref"])
    assert state.queue == QueueFacts(queue="inbox", delta=0, totalAfter=5, publisherAfter=2)
    encoded = state.model_dump_json()
    assert "orders" not in encoded and "order-17" not in encoded
    sql = connection.statements[0][0]
    # Only single closed fields are read from a stored body; never the body itself.
    assert "p.body->>'kind'" in sql and "p.body," not in sql and "FOR UPDATE OF i" in sql
    assert "isfinite(i.history_delete_by)" in sql
    # A removed message body leaves the kind and safety unknown, never guessed.
    message = facts | {
        "channel": "message",
        "source_id": str(uuid4()),
        "external_id": str(uuid4()),
        "type_ref": None,
        "state": "processed",
    }
    connection.answers[0] = ("FROM control.inbox i", message)
    removed = _adopted_inbox(cast(Connection, connection), receipt, lock=False)
    assert removed is not None and removed.messageKind is None and removed.safety is None
    connection.answers[0] = ("FROM control.inbox i", message | {"message_kind": "task.cancel"})
    stop = _adopted_inbox(cast(Connection, connection), receipt, lock=False)
    assert stop is not None and stop.safety is True
    # Facts that do not fit the closed types are skipped (fail closed).
    connection.answers[0] = ("FROM control.inbox i", message | {"source_id": "not-a-uuid"})
    assert _adopted_inbox(cast(Connection, connection), receipt, lock=False) is None
    connection.answers[0] = ("FROM control.inbox i", None)
    assert _adopted_inbox(cast(Connection, connection), receipt, lock=False) is None


def test_adopted_outbox_rows_keep_claims_and_receipts_without_status_paths() -> None:
    intent, message = uuid1(), str(uuid4())
    facts = {
        "intent_id": intent,
        "principal_id": uuid4(),
        "body_sha256": HASH,
        "state": "recorded",
        "claim_generation": 3,
        "claim_until": None,
        "attempt_generation": 2,
        "collected_at": None,
        "history_delete_by": None,
        "receipt_id": str(uuid4()),
        "command_id": message,
        "receipt_sha256": HASH,
        "recorded_at": NOW,
        "message_id": message,
        "message_kind": "task.cancel",
        "recipient_id": str(uuid4()),
    }
    connection = _Connection(
        [("FROM control.outbox o", facts), ("delivery_usage", 1), ("delivery_publishers", 1)]
    )
    state = _adopted_outbox(cast(Connection, connection), intent, lock=True)
    assert state is not None and state.receipt is not None and state.claim is not None
    assert state.claim.holderId is None and state.attempt == 2
    assert "statusPath" not in connection.statements[0][0]
    assert "isfinite(o.claim_until)" in connection.statements[0][0]
    assert delivery_subject("outbox", intent).version == 4
    pending = facts | {"state": "pending", "attempt_generation": 0}
    connection.answers[0] = ("FROM control.outbox o", pending)
    adopted = _adopted_outbox(cast(Connection, connection), intent, lock=False)
    assert adopted is not None and adopted.claim is None and adopted.receipt is None
    # An inconsistent legacy row (attempts without a claim) is skipped.
    connection.answers[0] = ("FROM control.outbox o", pending | {"attempt_generation": 1})
    assert _adopted_outbox(cast(Connection, connection), intent, lock=False) is None


@dataclass
class _Pools:
    connection: _Connection

    @contextlib.contextmanager
    def begin(self) -> Iterator[_Connection]:
        yield self.connection


def _sweeper(evidence: set[UUID], fail_after: int | None = None) -> tuple[DeliveryCapture, Any]:
    connection = _Connection()
    pools = _Pools(connection)
    capture = _capture("/profile.json")
    vars(capture.store).update(pools=SimpleNamespace(ordinary=pools, control=pools))
    record: dict[str, list[Any]] = {"saved": [], "published": [], "reserved": []}

    def prepare(
        connection: Any, operation: str, row: UUID, key: UUID, before: Any, **_: Any
    ) -> Any:
        if fail_after is not None and len(record["reserved"]) >= fail_after:
            raise ServiceFault("journal_unavailable")
        assert operation == "delivery_adopted" and before is None
        assert key == delivery_change_key(row, "delivery_adopted")
        record["reserved"].append(row)
        receipt = SimpleNamespace(transactionId=str(uuid4()), bindingSha256=HASH)
        plan = SimpleNamespace(changeId=str(key))
        return PreparedDelivery(cast(Any, plan), None, cast(Any, receipt), False, row)

    vars(capture).update(
        prepare=prepare,
        _adopted_state=lambda connection, family, row, lock=False: SimpleNamespace(row=row),
        _has_evidence=lambda connection, family, row: row in evidence,
        save=lambda connection, prepared, after: record["saved"].append(prepared.row_id),
        _publish_each=lambda keys: record["published"].extend(keys),
    )
    return capture, record


def test_adoption_writes_each_row_once_under_the_storage_lock() -> None:
    rows = [uuid4() for _ in range(3)]
    capture, record = _sweeper({rows[1]})
    assert capture._adopt_page("inbox", rows) == (2, rows[2])
    # A concurrent sweeper or captured owner recorded rows[1] first: one winner.
    assert record["saved"] == [rows[0], rows[2]]
    assert record["published"] == [
        delivery_change_key(rows[0], "delivery_adopted"),
        delivery_change_key(rows[2], "delivery_adopted"),
    ]
    pools = cast(Any, capture.store).pools
    statements = [sql for sql, _ in pools.ordinary.connection.statements]
    assert statements == ["SELECT singleton FROM control.storage_usage FOR UPDATE"]
    # Custody loss mid-page keeps what was reserved and leaves the rest for later.
    # The last visited row tells the sweep where to resume (decision 41).
    capture, record = _sweeper(set(), fail_after=1)
    assert capture._adopt_page("inbox", rows) == (1, rows[0])
    assert record["reserved"] == [rows[0]] and record["saved"] == [rows[0]]
    capture, record = _sweeper(set(), fail_after=0)
    assert capture._adopt_page("inbox", rows) == (0, None) and record["saved"] == []


def test_adoption_sweep_is_bounded_in_rows_and_pages() -> None:
    from mycelial.services import recovery_delivery_changes as module

    capture = _capture("/profile.json")
    pages: list[tuple[str, str]] = []

    def page(family: Any, cursor: str) -> list[UUID]:
        pages.append((family, cursor))
        return sorted(uuid4() for _ in range(module.MAX_ADOPTION_BATCH))

    vars(capture).update(
        _adoption_page=page, _adopt_page=lambda family, rows: (len(rows), rows[-1])
    )
    adopted = capture.adopt_due()
    assert len(pages) == module.MAX_ADOPTION_PAGES
    assert adopted == module.MAX_ADOPTION_PAGES * module.MAX_ADOPTION_BATCH
    # Each family gets half of the page budget, from its own cursor.
    half = module.MAX_ADOPTION_PAGES // 2
    assert [family for family, _ in pages] == ["inbox"] * half + ["outbox"] * half
    assert pages[0] == ("inbox", "00000000-0000-0000-0000-000000000000")
    assert pages[half] == ("outbox", "00000000-0000-0000-0000-000000000000")
    # An inactive capture stops the sweep without adopting anything.
    idle = _capture("/profile.json")
    vars(idle).update(_adoption_page=lambda family, cursor: None)
    assert idle.adopt_due() == 0


def _table_sweeper(
    tables: dict[str, list[UUID]], unfit: set[UUID], *, down: set[UUID] | None = None
) -> tuple[DeliveryCapture, set[UUID]]:
    """Run the real cursor and page logic over in-memory tables, like the SQL.

    ``_adoption_page`` returns rows above the cursor without evidence, in
    order, at most one batch. Unfit rows never get evidence; a row in
    ``down`` fails its reservation like a custody outage.
    """
    from mycelial.services import recovery_delivery_changes as module

    capture, record = _sweeper(set())
    evidence: set[UUID] = set()
    failing = down if down is not None else set()

    def page(family: Any, cursor: str) -> list[UUID]:
        rows = [row for row in tables[family] if str(row) > cursor and row not in evidence]
        return rows[: module.MAX_ADOPTION_BATCH]

    def adopted_state(connection: Any, family: Any, row: UUID, lock: bool = False) -> Any:
        if row in failing:
            raise ServiceFault("journal_unavailable")
        return None if row in unfit else SimpleNamespace(row=row)

    def save(connection: Any, prepared: Any, after: Any) -> None:
        evidence.add(prepared.row_id)

    vars(capture).update(
        _adoption_page=page,
        _adopted_state=adopted_state,
        _has_evidence=lambda connection, family, row: row in evidence,
        save=save,
    )
    del record
    return capture, evidence


def test_adoption_progresses_past_many_unfit_rows_and_serves_both_families() -> None:
    """R-3 (decision 41): unfit rows cannot starve later inbox rows or the outbox.

    300 unfit inbox rows sort before the adoptable ones, more than the 256
    rows of one poll's page budget. Restarting every poll at the nil cursor
    with one shared budget (the reverted sweep) would spend every page on
    them forever: no later inbox row and no outbox row would be adopted.
    """
    from mycelial.services import recovery_delivery_changes as module

    ordered = sorted((uuid4() for _ in range(310)), key=str)
    unfit, fit = set(ordered[:300]), ordered[300:]
    outbox = sorted((uuid4() for _ in range(5)), key=str)
    capture, evidence = _table_sweeper({"inbox": ordered, "outbox": outbox}, unfit)
    # The first poll already adopts the whole outbox: it has its own pages.
    assert capture.adopt_due() == len(outbox)
    assert evidence == set(outbox)
    budget = (module.MAX_ADOPTION_PAGES // 2) * module.MAX_ADOPTION_BATCH
    polls = 1
    while not set(fit) <= evidence:
        polls += 1
        assert polls <= -(-len(ordered) // budget) + 1, "the inbox cursor did not progress"
        capture.adopt_due()
    assert evidence == set(fit) | set(outbox)
    # The cursor wrapped at the end, so a new cycle revisits only the unfit rows.
    assert capture._adoption_cursors["inbox"] == "00000000-0000-0000-0000-000000000000"
    assert capture.adopt_due() == 0


def test_adoption_resumes_at_the_row_where_custody_failed() -> None:
    ordered = sorted((uuid4() for _ in range(40)), key=str)
    down = {ordered[20]}
    capture, evidence = _table_sweeper({"inbox": ordered, "outbox": []}, set(), down=down)
    capture.adopt_due()
    # The page stopped at the failing row; nothing after it was passed over.
    assert evidence == set(ordered[:20])
    assert capture._adoption_cursors["inbox"] == str(ordered[19])
    down.clear()
    capture.adopt_due()
    assert evidence == set(ordered)


# -- Schema, grants and backup classification (X2) ------------------------------------


def test_schema_81_classifies_only_the_new_relay_tables() -> None:
    from pathlib import Path

    from alembic.config import Config
    from alembic.script import ScriptDirectory

    from mycelial.services import control_backup_v80, control_backup_v81, database
    from mycelial.services.migrations.versions import v0081_delivery_changes as migration
    from mycelial.services.restore_records import SUPPORTED_CATALOGS

    config = Config()
    config.set_main_option("script_location", str(Path(database.__file__).with_name("migrations")))
    script = ScriptDirectory.from_config(config)
    # Later schemas (ticket 62's 0082) build on 81; it stays a single linear chain.
    assert script.get_heads() == [database.SCHEMA_REVISION]
    revision = script.get_revision("0081_delivery_changes")
    assert revision is not None and revision.down_revision == "0080_session_changes"
    assert SUPPORTED_CATALOGS["0081_delivery_changes"] == "control-v81"
    added = set(control_backup_v81.SOURCE_COLUMNS) - set(control_backup_v80.SOURCE_COLUMNS)
    assert added == {
        "recovery_delivery_changes",
        "recovery_delivery_gaps",
        "recovery_delivery_enrollment",
    }
    assert control_backup_v81.TABLES == control_backup_v80.TABLES
    assert all(
        control_backup_v81.SOURCE_COLUMNS[name] == columns
        for name, columns in control_backup_v80.SOURCE_COLUMNS.items()
    )
    source = Path(migration.__file__).read_text()
    # Decision 3: no inbox, outbox or counter column changes.
    for table in ("inbox", "outbox", "delivery_usage", "delivery_publishers"):
        assert f"ALTER TABLE control.{table} " not in source
    for table in ("changes", "gaps", "enrollment"):
        assert f"BEFORE TRUNCATE\n        ON control.recovery_delivery_{table}" in source
    with pytest.raises(RuntimeError):
        migration.downgrade()


def test_startup_probe_refuses_every_delivery_update_grant_but_terminal_receipt() -> None:
    """S-5: the startup probe checks table-level and every column-level UPDATE.

    ``has_table_privilege(..., 'UPDATE')`` misses a column-level grant, so the
    probe must enumerate every live column of the three delivery tables and
    allow only the relay's ``terminal_receipt``. The SQL itself was run against
    PostgreSQL 16 (see the Standards/Spec review, S-5); this test pins its shape
    and that ``check_ready`` executes it.
    """
    import inspect
    import re

    from mycelial.services import store

    probe = " ".join(store.DELIVERY_EVIDENCE_PRIVILEGE_PROBE.split())
    tables = ("changes", "gaps", "enrollment")
    for table in tables:
        # Table-level UPDATE, DELETE and TRUNCATE are refused on every table.
        assert (
            f"NOT has_table_privilege(current_user, 'control.recovery_delivery_{table}',"
            "'UPDATE,DELETE,TRUNCATE')"
        ) in probe
    # Every live column of the three tables is probed for a column-level grant.
    enumerated = re.search(r"a\.attrelid IN \((.*?)\)", probe)
    assert enumerated is not None
    assert {
        name.strip().strip("'").removesuffix("'::regclass")
        for name in enumerated.group(1).split(",")
    } == {f"control.recovery_delivery_{table}" for table in tables}
    assert "a.attnum > 0 AND NOT a.attisdropped" in probe
    assert "has_column_privilege(current_user, a.attrelid, a.attnum, 'UPDATE')" in probe
    # The only exempt column is the relay terminal, and the role must hold it.
    assert probe.count("a.attname =") == 1
    assert (
        "a.attrelid = 'control.recovery_delivery_changes'::regclass "
        "AND a.attname = 'terminal_receipt'"
    ) in probe
    assert probe.startswith(
        "SELECT has_column_privilege(current_user, "
        "'control.recovery_delivery_changes','terminal_receipt','UPDATE')"
    )
    source = inspect.getsource(store.ControlStore.check_ready)
    assert "text(DELIVERY_EVIDENCE_PRIVILEGE_PROBE)" in source
    # The narrower capsule-only probe is gone from startup.
    assert "'control.recovery_delivery_changes','capsule','UPDATE'" not in " ".join(source.split())


def test_runtime_role_never_gets_delete_update_or_truncate_on_delivery_evidence() -> None:
    from mycelial.services.operator import grant_runtime

    statements: list[str] = []
    connection = SimpleNamespace(
        dialect=SimpleNamespace(identifier_preparer=SimpleNamespace(quote=lambda name: name)),
        exec_driver_sql=statements.append,
        execute=lambda statement, *args: _Rows("agent"),
    )
    grant_runtime(cast(Any, connection), "mycelial_runtime")
    delivery = [sql for sql in statements if "recovery_delivery" in sql]
    assert delivery == [
        "GRANT SELECT,INSERT ON control.recovery_delivery_enrollment,"
        "control.recovery_delivery_changes,control.recovery_delivery_gaps TO mycelial_runtime",
        "GRANT UPDATE(terminal_receipt) ON control.recovery_delivery_changes TO mycelial_runtime",
    ]
