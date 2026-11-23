"""Capture the coordinator seam at its owner (ticket 48 WP2: P1, D1-D5 and X3).

``DeliveryCoordinator.process_one``, ``enqueue`` and ``dispatch_one`` are
driven against an in-memory SQL double and a capture double that builds the
real closed WP0 plans and validates every committed result with
``DeliveryChangePlan.validate_completion``. Relays become visible only when
the owning transaction commits, and a head is only returned once its relay
is published, mirroring ``DeliveryCapture.require_published``.

Proofs: N (normal, publication before acknowledgement or transport), O
(custody unavailable refuses with no SQL change), S (interruption before SQL
and after SQL before the terminal), R (exact retry and restart reuse keys and
attempts), C (a fenced or conflicting holder changes nothing) and L/X3
(historical publication never reruns a handler or re-sends; a D2 without D3
restores as ``uncertain`` with its slot held).
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4, uuid5

import pytest

from mycelial.services import coordinator as coordinator_module
from mycelial.services.contracts import validate_record as real_validate_record
from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery
from mycelial.services.recovery_delivery_change_types import (
    DeliveryChangePlan,
    InboxReceiptState,
    OutboxIntentState,
    delivery_change_key,
    delivery_subject,
    mandatory_rule,
    state_row_id,
)
from mycelial.services.recovery_delivery_changes import DeliveryHead, PreparedDelivery
from mycelial.services.settings import ServiceFault
from tests.test_delivery_capture import _Chain, _claimed, _custodian_replay, _event, _outbox, _plan

GENERATION = 7
PRIVATE_BODY = "private-body-text-never-recorded"
CLAIM_UNTIL = datetime(2026, 11, 23, 12, 0, 10, tzinfo=UTC)


# -- Doubles -----------------------------------------------------------------------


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
    """Answer statements by the first matching SQL fragment and record every one."""

    answers: list[tuple[str, Any]]
    statements: list[str] = field(default_factory=list)
    info: dict[str, Any] = field(default_factory=dict)
    saved: list[tuple[UUID, str, UUID, Any]] = field(default_factory=list)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Rows:
        sql = str(statement)
        self.statements.append(sql)
        for needle, value in self.answers:
            if needle in sql:
                return _Rows(value() if callable(value) else value)
        return _Rows(None)

    def begin_nested(self) -> contextlib.AbstractContextManager[None]:
        return contextlib.nullcontext()

    def executed(self, needle: str) -> bool:
        return any(needle in sql for sql in self.statements)


@dataclass
class _Capture:
    """Build real WP0 plans and validate results; heads follow published relays only."""

    active_value: bool = True
    unavailable: set[str] = field(default_factory=set)
    publish_fails: set[UUID] = field(default_factory=set)
    heads: dict[tuple[str, str], DeliveryHead] = field(default_factory=dict)
    committed: dict[UUID, tuple[str, str, Any]] = field(default_factory=dict)
    published: list[UUID] = field(default_factory=list)
    prepared: list[tuple[str, UUID, int]] = field(default_factory=list)
    connection: _Connection | None = None
    events: list[str] = field(default_factory=list)

    def active(self, connection: Any) -> bool:
        return self.active_value

    def _pending(self, family: str, row: str) -> bool:
        return any(
            (item[0], item[1]) == (family, row) and key not in self.published
            for key, item in self.committed.items()
        )

    def require_published(self, connection: Any, family: str, row_id: Any) -> DeliveryHead | None:
        if not self.active_value:
            return None
        row = str(row_id)
        head = self.heads.get((family, row))
        if self._pending(family, row) or head is None:
            raise ServiceFault("journal_capture_pending")
        return head

    head = require_published

    def prepare(
        self,
        connection: Any,
        operation: Any,
        row_id: Any,
        key: UUID,
        before: Any,
        *,
        parent_hash: str | None = None,
        **_: Any,
    ) -> PreparedDelivery | None:
        if not self.active_value:
            return None
        if operation in self.unavailable:
            raise ServiceFault("journal_unavailable")
        family: Any = "inbox" if operation == "inbox_processed" else "outbox"
        plan = DeliveryChangePlan(
            operation=operation,
            changeId=str(key),
            family=family,
            subjectId=str(delivery_subject(family, row_id)),
            mandatory=mandatory_rule(operation) == "always",
            parentHash=parent_hash,
            before=before,
        )
        if before is not None:
            head = self.require_published(connection, family, row_id)
            assert head is not None and (head.state, head.record_hash) == (before, parent_hash)
        position = len(self.connection.statements) if self.connection is not None else 0
        self.prepared.append((operation, key, position))
        self.events.append(f"prepare:{operation}")
        return PreparedDelivery(
            plan, cast(Any, object()), cast(Any, object()), False, UUID(str(row_id))
        )

    def save(self, connection: _Connection, prepared: PreparedDelivery, after: Any) -> None:
        prepared.plan.validate_completion(after)
        assert UUID(state_row_id(after)) == prepared.row_id
        connection.saved.append((prepared.key, prepared.plan.family, prepared.row_id, after))

    def commit(self, connection: _Connection) -> None:
        for key, family, row, after in connection.saved:
            self.committed[key] = (family, str(row), after)
        connection.saved.clear()

    def publish(self, key: UUID, **_: Any) -> None:
        if key in self.publish_fails:
            raise ServiceFault("journal_unavailable")
        family, row, after = self.committed[key]
        if key not in self.published:
            self.published.append(key)
            self.events.append(f"publish:{key}")
        self.heads[(family, row)] = DeliveryHead(after, uuid5(key, "terminal").hex * 2)

    def require_change(self, connection: Any, key: UUID, *, required: bool = False) -> None:
        if key not in self.published:
            raise ServiceFault("journal_capture_pending")

    def pending_keys(self) -> list[UUID]:
        return [key for key in self.committed if key not in self.published]


@dataclass
class _Pool:
    connection: _Connection
    capture: _Capture
    begun: int = 0

    @contextlib.contextmanager
    def begin(self) -> Iterator[_Connection]:
        self.begun += 1
        self.connection.saved.clear()
        yield self.connection
        self.capture.commit(self.connection)


@dataclass
class _Rig:
    coordinator: DeliveryCoordinator
    connection: _Connection
    capture: _Capture
    principal: UUID
    recipient: UUID
    sender: UUID
    network: UUID


def _rig(
    monkeypatch: pytest.MonkeyPatch,
    capture: _Capture | None = None,
    answers: list[tuple[str, Any]] | None = None,
) -> _Rig:
    capture = capture or _Capture()
    sender, network, principal, recipient = uuid4(), uuid4(), uuid4(), uuid4()
    connection = _Connection(
        list(answers or [])
        + [
            ("recovery_delivery_changes", lambda: capture.pending_keys()),
            ("FROM control.coordinator", SimpleNamespace(generation=GENERATION, holder=uuid4())),
            ("FROM control.delivery_usage", 3),
            ("FROM control.delivery_publishers", 1),
        ]
    )
    capture.connection = connection
    pool = _Pool(connection, capture)
    settings = SimpleNamespace(
        instance_id=str(sender),
        network_id=str(network),
        history_retention_seconds=3600,
        recovery_journal_profile=None,
    )
    store = SimpleNamespace(
        settings=settings,
        pools=SimpleNamespace(ordinary=pool, control=pool),
        delivery_changes=capture,
    )
    for name in (
        "require_schema",
        "check_disk",
        "require_record",
        "require_history",
        "prepare_records",
        "publish_records",
        "charge",
        "reserve_queue",
        "require_capture_barrier",
    ):
        monkeypatch.setattr(coordinator_module, name, lambda *a, **k: None)
    monkeypatch.setattr(coordinator_module, "complete_record", lambda *a, **k: None)
    monkeypatch.setattr(
        coordinator_module,
        "pin_history",
        lambda connection, collected, seconds: collected + timedelta(seconds=seconds),
    )

    def validate(name: str, value: Any) -> None:
        if name == "ApiReceipt":
            real_validate_record(name, value)

    monkeypatch.setattr(coordinator_module, "validate_record", validate)
    coordinator = DeliveryCoordinator(
        cast(Any, SimpleNamespace(store=store)), compatibility_only=True
    )
    coordinator.generation = GENERATION
    coordinator._valid_until = float("inf")
    monkeypatch.setattr(coordinator, "fence", lambda connection, expected=None: GENERATION)
    monkeypatch.setattr(
        coordinator, "fence_under_storage", lambda connection, expected=None: GENERATION
    )
    return _Rig(coordinator, connection, capture, principal, recipient, sender, network)


def _message(rig: _Rig, kind: str = "work.withdraw") -> dict[str, Any]:
    return {
        "messageId": str(uuid4()),
        "kind": kind,
        "senderAgentId": str(rig.sender),
        "recipientAgentId": str(rig.recipient),
        "networkId": str(rig.network),
        "body": PRIVATE_BODY,
    }


def _intent(rig: _Rig, kind: str = "work.withdraw") -> OutgoingDelivery:
    return OutgoingDelivery(uuid4(), rig.principal, _message(rig, kind))


def _published_event(rig: _Rig) -> InboxReceiptState:
    """A V1 event receipt whose terminal is published: the head P1 must extend."""
    event = _event(principalId=str(rig.principal))
    rig.capture.heads[("inbox", event.receiptId)] = DeliveryHead(event, "e" * 64)
    return event


def _inbox_row(rig: _Rig, event: InboxReceiptState) -> None:
    rig.connection.answers.insert(
        0,
        (
            "FROM control.inbox i",
            {"receipt_id": UUID(event.receiptId), "principal_id": rig.principal, "body": {"x": 1}},
        ),
    )


def _saved(capture: _Capture, operation: str) -> list[Any]:
    return [
        after
        for key, (_, _, after) in capture.committed.items()
        if any(op == operation and k == key for op, k, _ in capture.prepared)
    ]


def _recording(calls: list[Any]) -> Any:
    """A handler that records each processed body and stages no outbox intent."""

    def handler(body: dict[str, Any], connection: Any) -> list[OutgoingDelivery]:
        calls.append(body)
        return []

    return handler


def _sending(sent: list[Any]) -> Any:
    """A transport that records each body and returns an empty (invalid) reply."""

    def transport(body: dict[str, Any]) -> dict[str, Any]:
        sent.append(body)
        return {}

    return transport


# -- P1 and D1 ------------------------------------------------------------------------


def test_p1_processes_with_two_intents_and_publishes_d1_then_p1_before_returning(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    event = _published_event(rig)
    _inbox_row(rig, event)
    intents = (_intent(rig), _intent(rig, "task.cancel"))
    calls: list[dict[str, Any]] = []

    def handler(body: dict[str, Any], connection: Any) -> list[OutgoingDelivery]:
        calls.append(body)
        return list(intents)

    assert rig.coordinator.process_one(handler, outgoing=intents) is True
    assert len(calls) == 1
    receipt = UUID(event.receiptId)
    p1_key = delivery_change_key(receipt, "inbox_processed")
    d1_keys = [delivery_change_key(i.intent_id, "intent_enqueued") for i in intents]
    # N: every terminal published before acknowledgement, D1 before the P1 that names them.
    assert rig.capture.published == [*d1_keys, p1_key]
    # D1 was reserved before the P1 transaction and P1 before the claim mutation.
    claim = next(
        i for i, sql in enumerate(rig.connection.statements) if "SET claim_generation" in sql
    )
    positions = {op: pos for op, _, pos in rig.capture.prepared}
    assert positions["inbox_processed"] <= claim
    assert rig.capture.events[:3] == [
        "prepare:intent_enqueued",
        "prepare:intent_enqueued",
        "prepare:inbox_processed",
    ]
    (processed,) = _saved(rig.capture, "inbox_processed")
    assert processed.state == "processed" and processed.queue.delta == -1
    assert processed.processing.route == "coordinator"
    assert processed.processing.coordinatorGeneration == GENERATION
    assert processed.processing.holderId == str(rig.coordinator.holder)
    assert processed.processing.intentIds == sorted(str(i.intent_id) for i in intents)
    enqueued = _saved(rig.capture, "intent_enqueued")
    assert {e.intentId for e in enqueued} == {str(i.intent_id) for i in intents}
    for state in enqueued:
        assert state.state == "pending" and state.attempt == 0 and state.queue.delta == 1
        assert state.processingReceiptId == event.receiptId
        # Only the message identity is kept; the body never enters the record.
        assert PRIVATE_BODY not in state.model_dump_json()


def test_p1_custody_outage_refuses_before_any_claim_or_handler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch, _Capture(unavailable={"inbox_processed"}))
    _inbox_row(rig, _published_event(rig))
    handled: list[Any] = []
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        rig.coordinator.process_one(_recording(handled))
    # O: the row stays pending, the slot stays held and nothing committed.
    assert handled == []
    assert not rig.connection.executed("SET claim_generation")
    assert not rig.connection.executed("SET state='processed'")
    assert not rig.connection.executed("UPDATE control.delivery_usage")
    assert rig.capture.committed == {}


def test_p1_custody_outage_for_an_outbox_intent_refuses_the_whole_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch, _Capture(unavailable={"intent_enqueued"}))
    _inbox_row(rig, _published_event(rig))
    intent = _intent(rig)
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        rig.coordinator.process_one(lambda body, connection: [intent], outgoing=(intent,))
    assert not rig.connection.executed("FROM control.inbox i")
    assert rig.capture.committed == {}


def test_p1_requires_the_published_receipt_head_before_claiming(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    # An unadopted legacy row or a pending V1 has no published head (X1 guard).
    event = _event(principalId=str(rig.principal))
    _inbox_row(rig, event)
    handled: list[Any] = []
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        rig.coordinator.process_one(_recording(handled))
    assert handled == [] and not rig.connection.executed("SET claim_generation")


def test_p1_handler_rollback_leaves_nothing_and_the_retry_reuses_the_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    event = _published_event(rig)
    _inbox_row(rig, event)

    def crash(body: dict[str, Any], connection: Any) -> list[OutgoingDelivery]:
        raise RuntimeError("handler_crash")

    with pytest.raises(RuntimeError):
        rig.coordinator.process_one(crash)
    # S (before the owning commit): no relay, no publication.
    assert rig.capture.committed == {} and rig.capture.published == []
    assert rig.coordinator.process_one(lambda body, connection: []) is True
    # R: the retry reserved the identical deterministic key.
    keys = [key for op, key, _ in rig.capture.prepared if op == "inbox_processed"]
    assert keys == [delivery_change_key(UUID(event.receiptId), "inbox_processed")] * 2
    assert rig.capture.published == keys[:1]


def test_p1_cut_before_the_terminal_is_published_first_without_rerunning_the_handler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    event = _published_event(rig)
    _inbox_row(rig, event)
    key = delivery_change_key(UUID(event.receiptId), "inbox_processed")
    rig.capture.publish_fails.add(key)
    calls: list[Any] = []
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        rig.coordinator.process_one(_recording(calls))
    assert key in rig.capture.committed and key not in rig.capture.published
    # The row is processed now; the next call publishes the historical relay
    # before selecting anything and never reruns the handler (S, L).
    rig.capture.publish_fails.clear()
    rig.connection.answers.pop(0)
    assert rig.coordinator.process_one(_recording(calls)) is False
    assert rig.capture.published == [key] and len(calls) == 1


def test_p1_and_d1_keep_legacy_behaviour_while_capture_is_inactive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch, _Capture(active_value=False))
    _inbox_row(rig, _event(principalId=str(rig.principal)))
    intent = _intent(rig)
    assert rig.coordinator.process_one(lambda body, connection: [intent], outgoing=(intent,))
    assert rig.capture.prepared == [] and rig.capture.committed == {}
    assert rig.connection.executed("INSERT INTO control.outbox")


def test_d1_refuses_a_captured_intent_that_was_not_reserved_before_sql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        rig.coordinator.enqueue(cast(Any, rig.connection), _intent(rig))
    assert not rig.connection.executed("INSERT INTO control.outbox")
    assert not rig.connection.executed("INSERT INTO payload.deliveries")


def test_d1_exact_retry_deduplicates_on_the_published_head_and_conflicts_otherwise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import hashlib

    import rfc8785

    rig = _rig(monkeypatch)
    intent = _intent(rig)
    digest = hashlib.sha256(rfc8785.dumps(intent.message)).hexdigest()
    rig.connection.answers.insert(
        0,
        (
            "body_sha256,principal_id FROM control.outbox",
            {"body_sha256": digest, "principal_id": rig.principal},
        ),
    )
    # A pending or unadopted existing row denies the dependent use.
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        rig.coordinator.enqueue(cast(Any, rig.connection), intent)
    rig.capture.heads[("outbox", str(intent.intent_id))] = DeliveryHead(
        _outbox(intentId=str(intent.intent_id)), "f" * 64
    )
    rig.coordinator.enqueue(cast(Any, rig.connection), intent)
    assert not rig.connection.executed("INSERT INTO control.outbox")
    assert rig.capture.prepared == []
    changed = OutgoingDelivery(intent.intent_id, rig.principal, _message(rig))
    with pytest.raises(ServiceFault, match="conflict"):
        rig.coordinator.enqueue(cast(Any, rig.connection), changed)


def test_d1_reserves_new_intents_before_sql_and_skips_rows_that_already_exist(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exists = iter([1, None])
    rig = _rig(monkeypatch, answers=[("SELECT 1 FROM control.outbox", lambda: next(exists))])
    old, new = _intent(rig), _intent(rig)
    rig.coordinator.prepare_outgoing((old, new))
    # The existing row deduplicates in ``enqueue``; only the new one is reserved.
    assert [(op, key) for op, key, _ in rig.capture.prepared] == [
        ("intent_enqueued", delivery_change_key(new.intent_id, "intent_enqueued"))
    ]
    assert rig.connection.statements == [
        sql for sql in rig.connection.statements if sql.startswith("SELECT 1 FROM control.outbox")
    ]


# -- D2, D3, D4 and D5 ----------------------------------------------------------------


def _pending_intent(rig: _Rig, attempt: int = 0) -> tuple[OutboxIntentState, dict[str, Any]]:
    """A published D1 head and the matching selected outbox row."""
    message = _message(rig)
    import hashlib

    import rfc8785

    digest = hashlib.sha256(rfc8785.dumps(message)).hexdigest()
    state = _outbox(
        principalId=str(rig.principal),
        messageId=message["messageId"],
        recipientAgentId=str(rig.recipient),
        bodySha256=digest,
    )
    rig.capture.heads[("outbox", state.intentId)] = DeliveryHead(state, "d" * 64)
    row = {
        "intent_id": UUID(state.intentId),
        "body_sha256": digest,
        "attempt_generation": attempt,
        "collected_at": datetime.now(UTC),
        "history_delete_by": datetime.now(UTC) + timedelta(hours=1),
        "body": message,
    }
    rig.connection.answers[0:0] = [
        ("o.attempt_generation,o.collected_at", row),
        ("RETURNING claim_until", CLAIM_UNTIL),
        ("SET state='recorded'", rig.principal),
    ]
    return state, row


def _receipt(row: dict[str, Any], **changes: Any) -> dict[str, Any]:
    body = row["body"]
    return {
        "receiptId": str(uuid4()),
        "commandId": body["messageId"],
        "bodySha256": row["body_sha256"],
        "recordedAt": "2026-11-23T12:00:01Z",
        "state": "recorded",
        "statusPath": f"/v1/agents/{body['recipientAgentId']}/receipts/{body['messageId']}",
    } | changes


def test_d2_is_published_before_transport_and_d3_before_acknowledgement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    state, row = _pending_intent(rig)
    intent = UUID(state.intentId)
    claim_key = delivery_change_key(intent, "send_claimed", 1)
    record_key = delivery_change_key(intent, "send_recorded", 1)
    sent: list[dict[str, Any]] = []

    def transport(body: dict[str, Any]) -> dict[str, Any]:
        # D2: the spent claim is proven before any transport I/O.
        assert rig.capture.published == [claim_key]
        sent.append(body)
        return _receipt(row)

    assert rig.coordinator.dispatch_one(transport) is True
    assert len(sent) == 1
    assert rig.capture.published == [claim_key, record_key]
    (claimed,) = _saved(rig.capture, "send_claimed")
    assert claimed.state == "uncertain" and claimed.attempt == 1 and claimed.queue.delta == 0
    assert claimed.claim.coordinatorGeneration == GENERATION
    assert claimed.claim.holderId == str(rig.coordinator.holder)
    assert claimed.claim.claimUntil == "2026-11-23T12:00:10Z"
    (recorded,) = _saved(rig.capture, "send_recorded")
    assert recorded.state == "recorded" and recorded.queue.delta == -1
    assert recorded.receipt.commandId == state.messageId
    # Decision 10: statusPath is checked and dropped; no body enters a record.
    dumped = recorded.model_dump_json()
    assert "statusPath" not in dumped and "/receipts/" not in dumped and PRIVATE_BODY not in dumped


def test_d2_custody_outage_claims_nothing_and_sends_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch, _Capture(unavailable={"send_claimed"}))
    _pending_intent(rig)
    sent: list[Any] = []
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        rig.coordinator.dispatch_one(_sending(sent))
    assert sent == [] and not rig.connection.executed("SET state='uncertain'")
    assert rig.capture.committed == {}


def test_d2_cut_after_the_claim_commit_never_reaches_transport(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    state, _ = _pending_intent(rig)
    key = delivery_change_key(UUID(state.intentId), "send_claimed", 1)
    rig.capture.publish_fails.add(key)
    sent: list[Any] = []
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        rig.coordinator.dispatch_one(_sending(sent))
    # S: the claim is committed and spent, but nothing was sent.
    assert key in rig.capture.committed and sent == []
    assert not rig.connection.executed("SET state='recorded'")


def test_d2_requires_the_previous_terminal_and_a_matching_head(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    state, row = _pending_intent(rig, attempt=0)
    del rig.capture.heads[("outbox", state.intentId)]
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        rig.coordinator.dispatch_one(lambda body: {})
    assert not rig.connection.executed("SET state='uncertain'")
    # The published head and SQL disagree about the attempt: refuse.
    rig.capture.heads[("outbox", state.intentId)] = DeliveryHead(state, "d" * 64)
    row["attempt_generation"] = 3
    with pytest.raises(ServiceFault, match="journal_conflict"):
        rig.coordinator.dispatch_one(lambda body: {})
    assert not rig.connection.executed("SET state='uncertain'")


@pytest.mark.parametrize(
    "fault", ["lost_reply", "invalid_status_path", "local_clock", "receipt_v1"]
)
def test_d4_a_lost_or_invalid_reply_records_nothing_and_keeps_the_slot(
    monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    rig = _rig(monkeypatch)
    state, row = _pending_intent(rig)

    def transport(body: dict[str, Any]) -> dict[str, Any]:
        if fault == "lost_reply":
            raise OSError("reply_lost")
        if fault == "invalid_status_path":
            return _receipt(row, statusPath="/v1/elsewhere")
        if fault == "local_clock":
            return _receipt(row, recordedAt="2026-11-23T13:00:01+01:00")
        return _receipt(row, receiptId=str(UUID(int=uuid4().int, version=1)))

    with pytest.raises((OSError, ServiceFault)):
        rig.coordinator.dispatch_one(transport)
    # D4: no recorded update, no release, no D3; the claim stays uncertain.
    assert not rig.connection.executed("SET state='recorded'")
    assert not rig.connection.executed("UPDATE control.delivery_usage")
    assert _saved(rig.capture, "send_recorded") == []
    head = rig.capture.heads[("outbox", state.intentId)].state
    assert head.state == "uncertain" and head.attempt == 1 and head.receipt is None


def test_d4_retry_after_restart_is_a_new_claim_with_the_next_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    state, row = _pending_intent(rig)
    intent = UUID(state.intentId)

    def lose(body: dict[str, Any]) -> dict[str, Any]:
        raise OSError("reply_lost")

    with pytest.raises(OSError):
        rig.coordinator.dispatch_one(lose)
    first_claim = rig.capture.heads[("outbox", state.intentId)]
    # Restart: a new process identity; SQL keeps uncertain and the attempt count.
    restarted = DeliveryCoordinator(rig.coordinator.delivery, compatibility_only=True)
    restarted.generation = GENERATION + 1
    restarted._valid_until = float("inf")
    monkeypatch.setattr(restarted, "fence", lambda connection, expected=None: GENERATION + 1)
    row["attempt_generation"] = 1
    sent: list[Any] = []

    def deliver(body: dict[str, Any]) -> dict[str, Any]:
        sent.append(body)
        return _receipt(row)

    assert restarted.dispatch_one(deliver) is True
    # R: the same message, the next attempt, chained on the previous D2 terminal.
    assert sent == [row["body"]]
    second = delivery_change_key(intent, "send_claimed", 2)
    assert rig.capture.published[-2:] == [second, delivery_change_key(intent, "send_recorded", 2)]
    claims = _saved(rig.capture, "send_claimed")
    assert [c.attempt for c in claims] == [1, 2]
    assert (
        claims[1].claim.holderId
        == str(restarted.holder)
        != cast(Any, first_claim.state).claim.holderId
    )
    assert len(_saved(rig.capture, "send_recorded")) == 1


def test_d3_custody_outage_keeps_the_send_uncertain_and_held(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch, _Capture(unavailable={"send_recorded"}))
    state, row = _pending_intent(rig)
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        rig.coordinator.dispatch_one(lambda body: _receipt(row))
    assert not rig.connection.executed("SET state='recorded'")
    assert not rig.connection.executed("UPDATE control.delivery_usage")
    assert rig.capture.heads[("outbox", state.intentId)].state.state == "uncertain"


def test_d3_a_fenced_old_holder_cannot_record(monkeypatch: pytest.MonkeyPatch) -> None:
    rig = _rig(monkeypatch)
    state, row = _pending_intent(rig)
    newer_holder = str(uuid4())

    def transport(body: dict[str, Any]) -> dict[str, Any]:
        # Another holder claimed the next attempt after this claim expired.
        head = cast(Any, rig.capture.heads[("outbox", state.intentId)])
        newer = head.state.model_copy(
            update={
                "attempt": 2,
                "claim": head.state.claim.model_copy(update={"holderId": newer_holder}),
            }
        )
        rig.capture.heads[("outbox", state.intentId)] = DeliveryHead(newer, "9" * 64)
        return _receipt(row)

    with pytest.raises(ServiceFault, match="coordinator_fenced"):
        rig.coordinator.dispatch_one(transport)
    # C: the old holder's recorded update affects no row and writes no relay.
    assert not rig.connection.executed("SET state='recorded'")
    assert _saved(rig.capture, "send_recorded") == []


def test_d5_no_eligible_intent_or_receipt_reserves_or_sends_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    sent: list[Any] = []
    assert rig.coordinator.dispatch_one(_sending(sent)) is False
    assert rig.coordinator.process_one(_recording(sent)) is False
    assert sent == [] and rig.capture.prepared == []
    # The lazy denials stay in both selections (history bound, quarantine).
    selections = [sql for sql in rig.connection.statements if "LIMIT 1" in sql]
    assert selections and all(
        "retention_quarantine" in sql and "retention_history_bound" in sql for sql in selections
    )


def test_d2_resume_publishes_a_pending_claim_before_any_new_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = _rig(monkeypatch)
    state, _ = _pending_intent(rig)
    key = delivery_change_key(UUID(state.intentId), "send_claimed", 1)
    rig.capture.publish_fails.add(key)
    with pytest.raises(ServiceFault):
        rig.coordinator.dispatch_one(lambda body: {})
    rig.capture.publish_fails.clear()
    rig.connection.answers = [a for a in rig.connection.answers if "o.attempt" not in a[0]]
    assert rig.coordinator.dispatch_one(lambda body: {}) is False
    # L: publication reported the historical claim; nothing was re-sent.
    assert rig.capture.published == [key]


# -- X3: ambiguous sends at source loss ---------------------------------------------


def test_x3_a_claim_without_receipt_restores_uncertain_and_held() -> None:
    """D1 -> D2(1) -> D2(2) with no D3: authenticated, deferred, never recorded."""
    from mycelial.services.restore_journal import _delivery_parent

    chain = _Chain()
    intent = _outbox()
    root = chain.change(_plan("intent_enqueued", intent), intent)
    first = _claimed(intent)
    one = chain.change(_plan("send_claimed", first, intent, parentHash=root.recordHash), first)
    second = _claimed(first)
    plan = _plan(
        "send_claimed",
        second,
        first,
        parentHash=one.recordHash,
        changeId=str(delivery_change_key(intent.intentId, "send_claimed", 2)),
    )
    two = chain.change(plan, second)
    ledger = _custodian_replay(chain)
    assert all(t.terminal is not None for t in ledger.transactions.values())
    committed = {root.recordHash: root, one.recordHash: one}
    _delivery_parent(two.record, committed)
    latest = cast(Any, two.record.data).after
    assert latest.state == "uncertain" and latest.attempt == 2 and latest.receipt is None
    # The slot stays held: no record of the chain released it.
    deltas = [cast(Any, record.record.data).after.queue.delta for record in (root, one, two)]
    assert deltas == [1, 0, 0]
    from mycelial.services.restore_retention_projection import RETENTION_CAPSULE_TYPES

    assert not isinstance(two.record.data, RETENTION_CAPSULE_TYPES)


def test_x3_no_transition_records_or_refunds_a_send_without_a_receipt() -> None:
    intent = _outbox()
    claimed = _claimed(intent)
    refunded = claimed.model_copy(update={"queue": claimed.queue.model_copy(update={"delta": -1})})
    with pytest.raises(ValueError, match="delivery_queue_delta"):
        _plan("send_claimed", refunded, intent).validate_completion(refunded)
    with pytest.raises(Exception, match="delivery_outbox_receipt"):
        OutboxIntentState.model_validate(dict(claimed) | {"state": "recorded"})
