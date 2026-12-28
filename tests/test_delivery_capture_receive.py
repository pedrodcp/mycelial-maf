"""Inbox receipt capture at its owners: rows V1-V5 and X5 (ticket 48 WP1).

These unit tests drive the real ``DeliveryStore`` and ``WorkStore`` owner
methods over an in-memory, transactional inbox and a recorder that mirrors the
``DeliveryCapture`` custody contract. They check, per matrix row, the proof
cases the delivery matrix names:

- ``N`` the intent is reserved before the owning SQL, the relay is saved in the
  owning transaction with exactly the committed facts, and the terminal is
  published before the receipt is returned;
- ``O`` an ordinary receipt is refused while custody is unavailable, while a
  mandatory stop (V3) still commits with a sticky gap and dependents stay
  denied;
- ``S`` interruption before the SQL and after the SQL but before publication;
- ``R`` an exact retry reuses the deterministic key and returns the same
  receipt;
- ``C`` concurrent conflicting use has one winner and the loser changes
  nothing;
- ``L`` a spent identity is never re-admitted and no record ever reads a
  missing receipt as "not delivered" (X5).

Installed PostgreSQL behaviour is covered by
``tests/integration/test_recovery_delivery_receive_postgres.py``.
"""

from __future__ import annotations

import copy
import hashlib
import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4, uuid5

import pytest
import rfc8785
from sqlalchemy.exc import OperationalError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services import delivery as delivery_module
from mycelial.services import signal_events
from mycelial.services import work as work_module
from mycelial.services.delivery import DeliveryStore
from mycelial.services.recovery_delivery_change_types import (
    DeliveryChangePlan,
    InboxReceiptState,
    QueueFacts,
    delivery_change_key,
    delivery_subject,
    mandatory_rule,
    publisher_digest,
    stop_after_gap_key,
)
from mycelial.services.recovery_delivery_changes import (
    MAX_GAPS,
    MAX_PRINCIPAL_GAPS,
    DeliveryHead,
    PreparedDelivery,
)
from mycelial.services.settings import ServiceFault
from mycelial.services.store import PUBLISHER_CONTROL_LIMIT
from mycelial.services.work import WorkStore

INSTANCE = str(uuid4())
NETWORK = str(uuid4())


def _digest(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


# -- Capture recorder ---------------------------------------------------------------


@dataclass
class _Relay:
    plan: DeliveryChangePlan
    row: UUID
    after: InboxReceiptState
    published: bool = False


@dataclass
class _Gap:
    key: UUID
    principal: UUID | None


@dataclass
class FakeCapture:
    """Mirror ``DeliveryCapture``'s custody contract without a journal.

    ``custody`` models the independent custodian: reservation and publication
    fail while it is down. Mandatory reservations then return an unresolved
    intent, as the real capture does, so the restriction can commit a gap.
    """

    log: list[str]
    enabled: bool = True
    custody: bool = True
    prepared: list[tuple[str, UUID, UUID, str | None]] = field(default_factory=list)
    relays: dict[UUID, _Relay] = field(default_factory=dict)
    gaps: dict[UUID, _Gap] = field(default_factory=dict)

    def active(self, connection: Any) -> bool:
        return self.enabled

    def _rows(self, row: UUID) -> list[_Relay]:
        return [relay for relay in self.relays.values() if relay.row == row]

    def pending(self, connection: Any, family: str, row: UUID) -> bool:
        return row in self.gaps or any(not relay.published for relay in self._rows(row))

    def prepare(
        self,
        connection: Any,
        operation: Any,
        row_id: UUID,
        key: UUID,
        before: Any,
        *,
        after_gap: UUID | None = None,
        **_: Any,
    ) -> PreparedDelivery | None:
        if not self.enabled:
            return None
        mandatory = mandatory_rule(operation) == "always" and after_gap is None
        plan = DeliveryChangePlan(
            operation=operation,
            changeId=str(key),
            family="inbox",
            subjectId=str(delivery_subject("inbox", row_id)),
            mandatory=mandatory,
            afterGapChangeId=None if after_gap is None else str(after_gap),
            before=before,
        )
        self.log.append(f"prepare:{operation}")
        self.prepared.append((operation, row_id, key, plan.afterGapChangeId))
        if not mandatory:
            if after_gap is not None:
                gap = self.gaps.get(row_id)
                if gap is None or gap.key != after_gap or self._rows(row_id):
                    raise ServiceFault("journal_capture_pending")
            elif self.pending(connection, "inbox", row_id):
                raise ServiceFault("journal_capture_pending")
        if not self.custody:
            if not mandatory:
                raise ServiceFault("journal_unavailable")
            return PreparedDelivery(plan, None, None, True, row_id)
        return PreparedDelivery(plan, cast(Any, object()), cast(Any, object()), mandatory, row_id)

    def retain_gap(
        self,
        connection: Any,
        family: str,
        row_id: UUID,
        key: UUID,
        *,
        principal: UUID | None = None,
    ) -> None:
        if principal is not None:
            mine = sum(1 for gap in self.gaps.values() if gap.principal == principal)
            if mine >= MAX_PRINCIPAL_GAPS or len(self.gaps) >= MAX_GAPS:
                raise ServiceFault("journal_capacity_exceeded", 429)
        self.log.append("gap")
        self.gaps.setdefault(row_id, _Gap(key, principal))

    def save(
        self,
        connection: Any,
        prepared: PreparedDelivery | None,
        after: Any,
        *,
        gap_principal: UUID | None = None,
    ) -> None:
        if prepared is None:
            return
        try:
            prepared.plan.validate_completion(after)
        except ValueError:
            raise ServiceFault("journal_invalid_request", 400) from None
        assert UUID(after.receiptId) == prepared.row_id
        if prepared.receipt is None:
            self.retain_gap(connection, "inbox", prepared.row_id, prepared.key)
            return
        self.log.append(f"save:{prepared.plan.operation}")
        self.relays[prepared.key] = _Relay(prepared.plan, prepared.row_id, after)

    def publish_scope(self, family: str, row_id: UUID) -> None:
        self.log.append("publish")
        for relay in self._rows(row_id):
            if not relay.published:
                if not self.custody:
                    raise ServiceFault("journal_unavailable")
                relay.published = True

    def require_published(self, connection: Any, family: str, row_id: UUID) -> DeliveryHead | None:
        if not self.enabled:
            return None
        self.log.append("require")
        rows = self._rows(row_id)
        if not rows or any(not relay.published for relay in rows):
            raise ServiceFault("journal_capture_pending")
        latest = rows[-1]
        gap = self.gaps.get(row_id)
        if gap is not None and latest.plan.afterGapChangeId != str(gap.key):
            raise ServiceFault("journal_capture_pending")
        return DeliveryHead(latest.after, "a" * 64)


# -- In-memory owning database ---------------------------------------------------------


class _Result:
    """Answer the SQLAlchemy result methods the owners use."""

    def __init__(self, value: Any = None) -> None:
        self.value = value

    def scalar_one(self) -> Any:
        return self.value

    def scalar_one_or_none(self) -> Any:
        return self.value

    def mappings(self) -> _Result:
        return self

    def scalars(self) -> _Result:
        return self

    def one(self) -> Any:
        assert self.value is not None
        return self.value

    def one_or_none(self) -> Any:
        return self.value

    def all(self) -> list[Any]:
        return list(self.value or [])


@dataclass
class _Database:
    """A transactional stand-in for the inbox, queue counters and work rows."""

    capture: FakeCapture
    log: list[str]
    inbox: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    bodies: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    usage: int = 0
    publishers: dict[UUID, int] = field(default_factory=dict)
    publisher_bytes: dict[UUID, int] = field(default_factory=dict)
    sequence: int = 0
    requests: set[tuple[UUID, UUID]] = field(default_factory=set)
    tasks: set[tuple[UUID, UUID]] = field(default_factory=set)
    record_gap: bool = False
    fail: str | None = None
    info: dict[str, Any] = field(default_factory=dict)

    _STATE = ("inbox", "bodies", "usage", "publishers", "sequence", "record_gap")

    def snapshot(self) -> dict[str, Any]:
        state = {name: copy.deepcopy(getattr(self, name)) for name in self._STATE}
        state["relays"] = copy.deepcopy(self.capture.relays)
        state["gaps"] = copy.deepcopy(self.capture.gaps)
        return state

    def restore(self, state: dict[str, Any]) -> None:
        for name in self._STATE:
            setattr(self, name, state[name])
        self.capture.relays = state["relays"]
        self.capture.gaps = state["gaps"]

    @contextmanager
    def begin_nested(self) -> Iterator[None]:
        state = self.snapshot()
        try:
            yield None
        except BaseException:
            self.restore(state)
            raise

    def _find(self, values: dict[str, Any]) -> dict[str, Any] | None:
        for row in self.inbox.values():
            if (
                row["principal_id"] == values["principal"]
                and row["channel"] == values["channel"]
                and row["source_id"] == values["source"]
                and row["external_id"] == values["external"]
            ):
                return row
        return None

    def execute(self, statement: Any, values: dict[str, Any] | None = None) -> _Result:
        sql = " ".join(str(statement).split())
        values = values or {}
        if self.fail is not None and sql.startswith(self.fail):
            self.fail = None
            raise OperationalError(sql, {}, Exception("interrupted"))
        return self._dispatch(sql, values)

    def _dispatch(self, sql: str, values: dict[str, Any]) -> _Result:  # noqa: C901
        if sql in {
            "SELECT singleton FROM control.storage_usage FOR UPDATE",
            "SELECT pg_notify('mycelial_delivery','')",
        } or sql.startswith("SELECT 1 FROM control.delivery_publishers WHERE principal_id"):
            return _Result()
        if sql.startswith("SELECT receipt_id,body_sha256,receipt FROM control.inbox"):
            return _Result(self._find(values))
        if sql.startswith("SELECT receipt_id FROM control.inbox WHERE principal_id=:principal"):
            if "body_sha256=:sha" in sql:
                for row in self.inbox.values():
                    if row["source_id"] == values["sender"] and row["body_sha256"] == values["sha"]:
                        return _Result(row["receipt_id"])
                return _Result()
            found = self._find(values)
            return _Result(None if found is None else found["receipt_id"])
        if sql.startswith("SELECT body_sha256,receipt FROM control.inbox"):
            key = {
                "principal": values["principal"],
                "channel": "message",
                "source": values["sender"],
                "external": values["message"],
            }
            return _Result(self._find(key))
        if sql.startswith("SELECT receipt_id,receipt FROM control.inbox WHERE channel='message'"):
            rows = [
                row
                for row in self.inbox.values()
                if row["channel"] == "message" and row["external_id"] == values["command"]
            ]
            return _Result(rows[:2])
        if sql.startswith("SELECT EXISTS(SELECT FROM control.inbox WHERE receipt_id"):
            return _Result(values["id"] in self.inbox)
        if sql.startswith("SELECT first_change_id FROM control.recovery_delivery_gaps"):
            gap = self.capture.gaps.get(values["id"])
            return _Result(None if gap is None else gap.key)
        if sql.startswith("SELECT 1 FROM control.recovery_delivery_changes c JOIN control.inbox"):
            # Decision 37: an unpublished slot release (delta -1) of this publisher.
            for relay in self.capture.relays.values():
                owner = self.inbox.get(relay.row, {}).get("principal_id")
                if (
                    not relay.published
                    and relay.after.queue.delta == -1
                    and owner == values["principal"]
                ):
                    return _Result(1)
            return _Result()
        if sql.startswith("SELECT 1 FROM control.publication_usage"):
            used = self.publisher_bytes.get(values["principal"], 0)
            return _Result(1 if used + values["relay"] > values["limit"] else None)
        if sql.startswith("SELECT EXISTS(SELECT FROM control.recovery_delivery_changes"):
            return _Result(any(r.row == values["id"] for r in self.capture.relays.values()))
        if sql.startswith("UPDATE control.delivery_usage SET receipt_sequence"):
            self.sequence += 1
            return _Result(self.sequence)
        if sql.startswith("INSERT INTO control.delivery_publishers"):
            self.publishers.setdefault(values["id"], 0)
            return _Result()
        if sql.startswith("UPDATE control.delivery_usage SET inbox=inbox+:inbox"):
            if self.usage + values["inbox"] > 10_000:
                return _Result()
            self.usage += values["inbox"]
            return _Result(True)
        if sql.startswith("UPDATE control.delivery_publishers SET inbox=inbox+:inbox"):
            principal = values["principal"]
            if self.publishers[principal] + values["inbox"] > 1000:
                return _Result()
            self.publishers[principal] += values["inbox"]
            return _Result(principal)
        if sql.startswith("SELECT delete_by FROM control.work_requests"):
            return _Result(datetime.now(UTC) + timedelta(days=2))
        if sql.startswith("INSERT INTO payload.deliveries"):
            self.bodies[values["id"]] = json.loads(values["body"])
            return _Result()
        if sql.startswith("INSERT INTO control.inbox"):
            self.inbox[values["id"]] = {
                "receipt_id": values["id"],
                "principal_id": values["principal"],
                "channel": values["channel"],
                "source_id": values["source"],
                "external_id": values["external"],
                "body_sha256": values["digest"],
                "receipt": json.loads(values["receipt"]),
                "sequence": values["sequence"],
                "state": values["state"],
                "history_delete_by": values["history_until"],
            }
            self.log.append("sql:inbox")
            return _Result()
        if sql.startswith("SELECT i.receipt_id,i.principal_id"):
            row = self.inbox[values["id"]]
            receipt = row["receipt"]
            return _Result(
                row
                | {
                    "received_at": receipt.get("receivedAt", receipt.get("recordedAt")),
                    "type_ref": receipt.get("typeRef"),
                    "message_kind": self.bodies[values["id"]].get("kind"),
                    "first_bound": True,
                }
            )
        if sql == "SELECT inbox FROM control.delivery_usage WHERE singleton":
            return _Result(self.usage)
        if sql.startswith("SELECT inbox FROM control.delivery_publishers"):
            return _Result(self.publishers.get(values["principal"]))
        if sql.startswith("UPDATE control.inbox SET state='processed'"):
            pending = self.inbox.get(values["id"])
            if pending is None or pending["state"] != "pending":
                return _Result()
            pending["state"] = "processed"
            return _Result(pending["principal_id"])
        if sql == "UPDATE control.delivery_usage SET inbox=inbox-1 WHERE singleton":
            self.usage -= 1
            return _Result()
        if sql.startswith("UPDATE control.delivery_publishers SET inbox=inbox-1"):
            self.publishers[values["id"]] -= 1
            return _Result()
        if sql.startswith("UPDATE control.retention_health SET capture_gap=true"):
            self.record_gap = True
            return _Result()
        if sql.startswith("SELECT 1 FROM control.work_tasks"):
            return _Result(1 if (values["task"], values["sender"]) in self.tasks else None)
        if sql.startswith("SELECT 1 FROM control.work_requests"):
            return _Result(1 if (values["sender"], values["request"]) in self.requests else None)
        raise AssertionError(f"unexpected SQL: {sql}")


@dataclass
class _Pool:
    """Roll the in-memory state back when the owning transaction raises."""

    database: _Database

    @contextmanager
    def begin(self) -> Iterator[_Database]:
        state = self.database.snapshot()
        try:
            yield self.database
        except BaseException:
            self.database.restore(state)
            raise


@dataclass
class _Harness:
    database: _Database
    capture: FakeCapture
    store: Any
    delivery: DeliveryStore
    log: list[str]


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch) -> _Harness:
    log: list[str] = []
    capture = FakeCapture(log)
    database = _Database(capture, log)
    pool = _Pool(database)
    store = SimpleNamespace(
        settings=SimpleNamespace(
            instance_id=INSTANCE,
            network_id=NETWORK,
            kind="agent",
            history_retention_seconds=86_400,
            recovery_journal_profile="/protected/profile.json",
        ),
        pools=SimpleNamespace(ordinary=pool, control=pool),
        delivery_changes=capture,
        assert_identity_current=lambda connection, identity: None,
        require_quota_publication=lambda connection, *args: None,
        authorize=lambda *args: None,
    )
    # Storage quota (ticket 44), the history pin and first-bound completion
    # (ticket 41) are other tickets' owners; they keep their own tests.
    monkeypatch.setattr(delivery_module, "charge", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        delivery_module,
        "pin_history",
        lambda connection, collected, seconds: collected + timedelta(days=1),
    )
    monkeypatch.setattr(delivery_module, "complete_record", lambda *args, **kwargs: None)
    return _Harness(database, capture, store, DeliveryStore(cast(Any, store)), log)


def _identity(principal: UUID | None = None) -> AuthenticatedIdentity:
    return AuthenticatedIdentity(
        principal_id=principal or uuid4(),
        receiver_id=UUID(INSTANCE),
        token_id=str(uuid4()),
        proof_id=str(uuid4()),
        scopes=frozenset({"peer:message:deliver", "peer:work:request", "peer:task:cancel"}),
    )


# -- V1: owner and peer event receipts ------------------------------------------------


def _event(event_id: str = "upstream-42") -> bytes:
    return rfc8785.dumps(
        {
            "sourceId": "warehouse-secret-source",
            "eventId": event_id,
            "typeRef": {"name": "changed", "version": "1"},
            "payload": {"private": "event-body-value"},
        }
    )


@pytest.fixture
def events(harness: _Harness, monkeypatch: pytest.MonkeyPatch) -> _Harness:
    log = harness.log

    class _Retention:
        def __init__(self, store: Any) -> None:
            pass

        def schema(self, connection: Any, source: Any) -> dict[str, Any]:
            return {"type": "object"}

    monkeypatch.setattr(delivery_module, "require_schema", lambda *args, **kwargs: None)
    monkeypatch.setattr(delivery_module, "EventSourceRetention", _Retention)
    monkeypatch.setattr(delivery_module, "validate_instance", lambda *args: None)
    monkeypatch.setattr(signal_events, "validate_signal_source", lambda grant: None)
    monkeypatch.setattr(
        delivery_module, "prepare_records", lambda *args, **kwargs: log.append("prepare_records")
    )
    monkeypatch.setattr(
        delivery_module, "publish_records", lambda *args: log.append("publish_records")
    )
    monkeypatch.setattr(
        delivery_module, "require_record", lambda *args: log.append("require_record")
    )
    return harness


def test_v1_event_receipt_reserves_before_sql_and_publishes_before_return(
    events: _Harness,
) -> None:
    identity = _identity()
    receipt = events.delivery.receive_event(identity, _event())
    receipt_id = UUID(receipt["receiptId"])
    # N: intent next to the first-bound record, relay with the inbox row, and the
    # terminal published and required before the receipt is returned.
    assert events.log == [
        "prepare_records",
        "prepare:receipt_recorded",
        "sql:inbox",
        "save:receipt_recorded",
        "publish_records",
        "publish",
        "require_record",
        "require",
    ]
    relay = events.capture.relays[delivery_change_key(receipt_id, "receipt_recorded")]
    assert relay.published and relay.row == receipt_id
    after = relay.after
    assert after.state == "pending" and after.channel == "event" and after.safety is False
    assert after.receiptSequence == receipt["receiptSequence"]
    assert after.receivedAt == receipt["receivedAt"]
    assert after.queue.delta == 1 and after.queue.publisherAfter == 1
    assert after.sourceSha256 == publisher_digest("warehouse-secret-source")
    assert after.eventSha256 == publisher_digest("upstream-42")
    assert after.typeSha256 == publisher_digest({"name": "changed", "version": "1"})
    assert after.firstBoundRecordId == str(receipt_id)
    # Decision 12: publisher strings and bodies never enter the record.
    recorded = after.model_dump_json()
    for secret in ("warehouse-secret-source", "upstream-42", "event-body-value", "statusPath"):
        assert secret not in recorded


def test_v1_custody_outage_refuses_the_event_without_row_or_slot(events: _Harness) -> None:
    events.capture.custody = False
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        events.delivery.receive_event(_identity(), _event())
    # O: nothing committed, no queue slot and no receipt sequence were spent.
    assert events.database.inbox == {} and events.database.usage == 0
    assert events.database.sequence == 0 and events.capture.relays == {}


def test_v1_interruption_before_sql_retries_with_the_same_key(events: _Harness) -> None:
    identity = _identity()
    events.database.fail = "INSERT INTO control.inbox"
    with pytest.raises(ServiceFault, match="^storage_unavailable$"):
        events.delivery.receive_event(identity, _event())
    assert events.database.inbox == {} and events.capture.relays == {}
    receipt = events.delivery.receive_event(identity, _event())
    # R: the same deterministic receipt and change key are reserved again.
    keys = [key for _, _, key, _ in events.capture.prepared]
    assert len(keys) == 2 and keys[0] == keys[1]
    assert keys[0] == delivery_change_key(UUID(receipt["receiptId"]), "receipt_recorded")


def test_v1_cut_before_terminal_publishes_on_retry_and_returns_the_same_receipt(
    events: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = _identity()
    original = events.capture.publish_scope

    def lost(family: str, row: UUID) -> None:
        raise ServiceFault("journal_unavailable")

    monkeypatch.setattr(events.capture, "publish_scope", lost)
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        events.delivery.receive_event(identity, _event())
    (relay,) = events.capture.relays.values()
    assert not relay.published and len(events.database.inbox) == 1
    monkeypatch.setattr(events.capture, "publish_scope", original)
    events.log.clear()
    retry = events.delivery.receive_event(identity, _event())
    # S/V4: the redelivery reserves nothing new, publishes first, then returns.
    assert UUID(retry["receiptId"]) == relay.row and relay.published
    assert "prepare:receipt_recorded" not in events.log
    assert events.log.index("publish") < events.log.index("require")
    assert len(events.capture.relays) == 1 and events.database.usage == 1


def test_v1_concurrent_duplicate_and_last_publisher_slot_have_one_winner(
    events: _Harness,
) -> None:
    identity = _identity()
    first = events.delivery.receive_event(identity, _event())
    assert events.delivery.receive_event(identity, _event()) == first
    assert len(events.capture.relays) == 1
    # Fill the publisher's inbox to its last slot; a different event then loses.
    events.database.publishers[identity.principal_id] = 1000
    before = events.database.snapshot()
    with pytest.raises(ServiceFault, match="^rate_limited$"):
        events.delivery.receive_event(identity, _event("another-event"))
    after = events.database.snapshot()
    assert after["inbox"] == before["inbox"] and after["relays"] == before["relays"]


def _pending_release(events: _Harness, receipt_id: UUID) -> None:
    """Commit a processing release (P1/P2 shape) of one receipt without its terminal."""
    (head,) = [relay for relay in events.capture.relays.values() if relay.row == receipt_id]
    row = events.database.inbox[receipt_id]
    row["state"] = "processed"
    events.database.usage -= 1
    events.database.publishers[row["principal_id"]] -= 1
    after = head.after.model_copy(
        update={
            "state": "processed",
            "queue": QueueFacts(queue="inbox", delta=-1, totalAfter=0, publisherAfter=0),
        }
    )
    release = _Relay(head.plan, receipt_id, after, published=False)
    events.capture.relays[delivery_change_key(receipt_id, "event_ingested")] = release


@pytest.mark.parametrize("cause", ["queue", "budget", "release"])
def test_v1_refused_receipt_never_charges(
    events: _Harness, monkeypatch: pytest.MonkeyPatch, cause: str
) -> None:
    """A charge reserves in custody and a rollback keeps it, so a refusal comes first."""
    identity = _identity()
    first = UUID(events.delivery.receive_event(identity, _event())["receiptId"])
    if cause == "queue":
        events.database.publishers[identity.principal_id] = 1000
    elif cause == "budget":
        events.database.publisher_bytes[identity.principal_id] = PUBLISHER_CONTROL_LIMIT
    else:
        _pending_release(events, first)
    charges: list[Any] = []
    monkeypatch.setattr(delivery_module, "charge", lambda *args, **kwargs: charges.append(args))
    code = "journal_capture_pending" if cause == "release" else "rate_limited"
    with pytest.raises(ServiceFault, match=f"^{code}$"):
        events.delivery.receive_event(identity, _event("another-event"))
    assert charges == []


def test_v1_new_slot_waits_for_the_publishers_release_terminal(events: _Harness) -> None:
    identity = _identity()
    first = events.delivery.receive_event(identity, _event())
    _pending_release(events, UUID(first["receiptId"]))
    before = events.database.snapshot()
    # Decision 37: the freed slot is not reused before the release is proven.
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        events.delivery.receive_event(identity, _event("next-event"))
    after = events.database.snapshot()
    assert after["inbox"] == before["inbox"] and after["usage"] == before["usage"]
    assert after["sequence"] == before["sequence"]
    # Another publisher's queue is independent of this release.
    assert "receiptId" in events.delivery.receive_event(_identity(), _event("other"))
    # Once the terminal is published the exact retry reuses its intent and succeeds.
    # (Rolled-back transactions restore copies, so look the relay up again.)
    key = delivery_change_key(UUID(first["receiptId"]), "event_ingested")
    events.capture.relays[key].published = True
    retry = events.delivery.receive_event(identity, _event("next-event"))
    assert retry["receiptId"] != first["receiptId"]
    keys = [key for _, row, key, _ in events.capture.prepared if row == UUID(retry["receiptId"])]
    assert len(keys) == 2 and keys[0] == keys[1]
    assert events.database.publishers[identity.principal_id] == 1


def test_v1_spent_identity_is_never_readmitted(events: _Harness) -> None:
    identity = _identity()
    first = events.delivery.receive_event(identity, _event())
    events.log.clear()
    again = events.delivery.receive_event(identity, _event())
    # L: the spent identity reuses its original receipt; no new intent or relay.
    assert again == first
    assert not any(entry.startswith(("prepare:", "save:")) for entry in events.log)
    # A row with no relay (a restored or unadopted receipt) is denied, not re-admitted.
    events.capture.relays.clear()
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        events.delivery.receive_event(identity, _event())
    assert len(events.database.inbox) == 1 and events.capture.relays == {}


def test_v4_conflicting_event_digest_is_still_a_conflict(events: _Harness) -> None:
    identity = _identity()
    events.delivery.receive_event(identity, _event())
    changed = json.loads(_event())
    changed["payload"] = {"private": "different"}
    with pytest.raises(ServiceFault, match="^conflict$"):
        events.delivery.receive_event(identity, rfc8785.dumps(changed))


def test_ordinary_receipt_without_reserved_intent_is_refused(harness: _Harness) -> None:
    identity = _identity()
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        harness.delivery._receive(
            cast(Any, harness.database),
            identity,
            "event",
            "source",
            "event",
            {"typeRef": {"name": "n", "version": "1"}},
            "e" * 64,
        )
    assert harness.database.inbox == {} and harness.database.sequence == 0


def test_inactive_capture_keeps_the_legacy_receipt_path(events: _Harness) -> None:
    events.capture.enabled = False
    receipt = events.delivery.receive_event(_identity(), _event())
    assert receipt["processingState"] == "pending"
    assert events.capture.relays == {} and events.capture.prepared == []


# -- V2/V3: work message and stop receipts ---------------------------------------------


def _message(kind: str, sender: UUID, **payload: Any) -> dict[str, Any]:
    return {
        "protocolVersion": "1",
        "kind": kind,
        "messageId": str(uuid4()),
        "sentAt": "2026-11-23T12:00:00Z",
        "networkId": NETWORK,
        "senderAgentId": str(sender),
        "recipientAgentId": INSTANCE,
        "payload": payload,
    }


@pytest.fixture
def work(harness: _Harness, monkeypatch: pytest.MonkeyPatch) -> WorkStore:
    """Use the real WorkStore owners; only peer validation (ticket 41) is skipped."""
    store = object.__new__(WorkStore)
    store.store = harness.store
    store.delivery = harness.delivery

    def seam(
        connection: Any,
        identity: AuthenticatedIdentity,
        content: bytes,
        *,
        safety: bool = False,
        delivery: PreparedDelivery | None = None,
    ) -> dict[str, Any]:
        body = json.loads(content)
        return harness.delivery._receive(
            connection,
            identity,
            "message",
            body["senderAgentId"],
            body["messageId"],
            body,
            _digest(body),
            safety=safety,
            delivery=delivery,
        )

    monkeypatch.setattr(harness.delivery, "_receive_work_message", seam)
    store.disclosures = cast(Any, SimpleNamespace(assert_current=lambda *args: None))
    monkeypatch.setattr(
        work_module,
        "require_peer",
        lambda store, connection, identity, scope, agent=None: UUID(agent),
    )
    monkeypatch.setattr(
        work_module, "prepare_records", lambda *args, **kwargs: harness.log.append("records")
    )
    return store


def _prepare(work: WorkStore, identity: AuthenticatedIdentity, message: dict[str, Any]) -> Any:
    """Reserve through the real ``_prepare_inbox``; content kinds carry a disclosure permit."""
    stop = message["kind"] in {"work.withdraw", "task.cancel"}
    return work._prepare_inbox(identity, message, None if stop else cast(Any, object()))


def test_v2_message_receipt_is_processed_and_saved_with_a_net_zero_queue_delta(
    harness: _Harness, work: WorkStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = _identity()
    message = _message("work.request", uuid4(), requestId=str(uuid4()))
    delivery = _prepare(work, identity, message)
    assert harness.log[:2] == ["records", "prepare:message_received"]
    receipt_id = delivery.row_id
    receipt = work._receipt(
        cast(Any, harness.database), identity, rfc8785.dumps(message), delivery=delivery
    )
    relay = harness.capture.relays[delivery_change_key(receipt_id, "message_received")]
    after = relay.after
    assert UUID(receipt["receiptId"]) == receipt_id
    # Reserve and release in one transaction: processed, net delta 0, slot free.
    assert after.state == "processed" and after.safety is False
    assert after.messageKind == "work.request" and after.messageId == message["messageId"]
    assert after.queue.delta == 0 and after.queue.publisherAfter == 0
    assert harness.database.usage == 0
    assert "statusPath" not in after.model_dump_json()


def test_v2_prepare_inbox_reserves_after_the_first_bound_and_refuses_without_custody(
    harness: _Harness, work: WorkStore
) -> None:
    identity = _identity()
    message = _message("work.withdraw", uuid4(), requestId=str(uuid4()))
    prepared = _prepare(work, identity, message)
    assert harness.log[:2] == ["records", "prepare:stop_received"]
    assert prepared is not None and prepared.mandatory
    assert prepared.key == delivery_change_key(prepared.row_id, "stop_received")
    # An ordinary message's reservation raises while custody is unavailable (O).
    harness.capture.custody = False
    request = _message("work.request", uuid4(), requestId=str(uuid4()))
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        _prepare(work, identity, request)
    assert harness.database.inbox == {} and harness.capture.relays == {}


def test_v2_lost_reply_retry_returns_the_same_receipt_after_publication(
    harness: _Harness, work: WorkStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = _identity()
    message = _message("work.request", uuid4(), requestId=str(uuid4()))
    delivery = _prepare(work, identity, message)
    receipt = work._receipt(
        cast(Any, harness.database), identity, rfc8785.dumps(message), delivery=delivery
    )
    monkeypatch.setattr(work, "_membership", lambda sender: None)
    monkeypatch.setattr(work, "_current", lambda connection, membership: None)
    harness.log.clear()
    # R: the redelivery publishes the pending relay first and returns the receipt.
    assert work._known_receipt(identity, message) == receipt
    assert harness.log == ["publish", "require"]
    # C: a second concurrent delivery of the same messageId records nothing new.
    again = work._receipt(
        cast(Any, harness.database), identity, rfc8785.dumps(message), delivery=delivery
    )
    assert again == receipt and len(harness.capture.relays) == 1


def test_v3_stop_receipt_is_saved_as_a_mandatory_safety_record(
    harness: _Harness, work: WorkStore
) -> None:
    identity = _identity()
    message = _message("work.withdraw", uuid4(), requestId=str(uuid4()))
    delivery = _prepare(work, identity, message)
    receipt = work._stop_receipt(
        cast(Any, harness.database),
        identity,
        rfc8785.dumps(message),
        capture_gap=False,
        delivery=delivery,
    )
    relay = harness.capture.relays[delivery_change_key(UUID(receipt["receiptId"]), "stop_received")]
    assert relay.plan.mandatory and relay.after.safety is True
    assert relay.after.state == "processed" and relay.after.queue.delta == 0
    assert harness.database.usage == 0 and harness.capture.gaps == {}


def test_v3_stop_commits_with_a_gap_during_custody_outage(
    harness: _Harness, work: WorkStore
) -> None:
    identity = _identity()
    sender, request = uuid4(), uuid4()
    harness.database.requests.add((sender, request))
    message = _message("work.withdraw", sender, requestId=str(request))
    harness.capture.custody = False
    delivery = _prepare(work, identity, message)
    assert delivery is not None and delivery.receipt is None
    receipt = work._stop_receipt(
        cast(Any, harness.database),
        identity,
        rfc8785.dumps(message),
        capture_gap=False,
        delivery=delivery,
    )
    receipt_id = UUID(receipt["receiptId"])
    # O: the stop's receipt row commits with a sticky gap and no relay ...
    assert receipt_id in harness.database.inbox and harness.capture.relays == {}
    assert harness.capture.gaps[receipt_id].key == delivery_change_key(receipt_id, "stop_received")
    # ... and its deduplicated return stays denied (V4), even after custody returns.
    harness.capture.custody = True
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        harness.capture.require_published(None, "inbox", receipt_id)


def test_v3_stop_without_inbox_row_keeps_a_deterministic_gap(
    harness: _Harness, work: WorkStore
) -> None:
    identity = _identity()
    sender, task = uuid4(), uuid4()
    harness.database.tasks.add((task, sender))
    message = _message("task.cancel", sender, taskRef={"taskId": str(task)})
    result = work._stop_receipt(
        cast(Any, harness.database), identity, rfc8785.dumps(message), capture_gap=True
    )
    # X5: the empty response is not a denial; only the gap records the missing proof.
    assert result == {} and harness.database.inbox == {} and harness.database.record_gap
    receipt_id = UUID(
        harness.delivery.admission(
            cast(Any, harness.database),
            identity,
            "message",
            str(sender),
            message["messageId"],
            _digest(message),
        ).key
    )
    gap = harness.capture.gaps[receipt_id]
    assert gap.key == uuid5(receipt_id, "stop_received") and gap.principal is None
    assert harness.capture.relays == {} and harness.database.usage == 0


def test_v3_unknown_subject_gaps_are_bounded_per_principal(
    harness: _Harness, work: WorkStore
) -> None:
    identity = _identity()
    for _ in range(MAX_PRINCIPAL_GAPS):
        message = _message("work.withdraw", uuid4(), requestId=str(uuid4()))
        work._stop_receipt(
            cast(Any, harness.database), identity, rfc8785.dumps(message), capture_gap=True
        )
    assert {gap.principal for gap in harness.capture.gaps.values()} == {identity.principal_id}
    refused = _message("work.withdraw", uuid4(), requestId=str(uuid4()))
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$") as raised:
        work._stop_receipt(
            cast(Any, harness.database), identity, rfc8785.dumps(refused), capture_gap=True
        )
    assert raised.value.status == 429
    # A stop on an existing request is never refused at the bound.
    sender, request = uuid4(), uuid4()
    harness.database.requests.add((sender, request))
    known = _message("work.withdraw", sender, requestId=str(request))
    assert (
        work._stop_receipt(
            cast(Any, harness.database), identity, rfc8785.dumps(known), capture_gap=True
        )
        == {}
    )
    assert len(harness.capture.gaps) == MAX_PRINCIPAL_GAPS + 1


def test_v3_failed_safety_receipt_still_commits_the_stop_with_a_gap(
    harness: _Harness, work: WorkStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = _identity()
    sender, request = uuid4(), uuid4()
    harness.database.requests.add((sender, request))
    message = _message("work.withdraw", sender, requestId=str(request))
    delivery = _prepare(work, identity, message)

    def pressure(*args: Any, **kwargs: Any) -> None:
        raise ServiceFault("storage_pressure")

    monkeypatch.setattr(delivery_module, "charge", pressure)
    result = work._stop_receipt(
        cast(Any, harness.database),
        identity,
        rfc8785.dumps(message),
        capture_gap=False,
        delivery=delivery,
    )
    # S: the savepoint rolled the receipt back; the stop keeps a delivery gap.
    assert result == {} and harness.database.inbox == {}
    assert delivery is not None and delivery.row_id in harness.capture.gaps


def test_v3_redelivery_after_a_gap_records_the_after_gap_receipt(
    harness: _Harness, work: WorkStore
) -> None:
    identity = _identity()
    sender, request = uuid4(), uuid4()
    harness.database.requests.add((sender, request))
    message = _message("work.withdraw", sender, requestId=str(request))
    content = rfc8785.dumps(message)
    work._stop_receipt(cast(Any, harness.database), identity, content, capture_gap=True)
    (receipt_id,) = harness.capture.gaps
    # Decision 6/20: once custody returns the same stop records an ordinary
    # receipt that names the gap, under a distinct deterministic key.
    delivery = _prepare(work, identity, message)
    assert delivery is not None and not delivery.mandatory
    assert delivery.key == stop_after_gap_key(receipt_id)
    receipt = work._stop_receipt(
        cast(Any, harness.database), identity, content, capture_gap=False, delivery=delivery
    )
    harness.capture.publish_scope("inbox", receipt_id)
    head = harness.capture.require_published(None, "inbox", receipt_id)
    assert head is not None and UUID(receipt["receiptId"]) == receipt_id
    relay = harness.capture.relays[stop_after_gap_key(receipt_id)]
    assert relay.plan.afterGapChangeId == str(uuid5(receipt_id, "stop_received"))


def test_only_active_capture_records_a_stop_gap(harness: _Harness, work: WorkStore) -> None:
    identity = _identity()
    harness.capture.enabled = False
    legacy = _message("work.withdraw", uuid4(), requestId=str(uuid4()))
    content = rfc8785.dumps(legacy)
    assert (
        work._stop_receipt(cast(Any, harness.database), identity, content, capture_gap=True) == {}
    )
    # Inactive capture keeps the legacy path: only the record gap, no delivery gap.
    assert harness.capture.gaps == {} and harness.database.record_gap
    harness.capture.enabled = True
    captured = _message("work.withdraw", uuid4(), requestId=str(uuid4()))
    content = rfc8785.dumps(captured)
    assert (
        work._stop_receipt(cast(Any, harness.database), identity, content, capture_gap=True) == {}
    )
    assert len(harness.capture.gaps) == 1


# -- V4/V5: deduplicated returns and receipt reads ---------------------------------------


def test_v4_known_receipt_is_denied_while_its_relay_cannot_publish(
    harness: _Harness, work: WorkStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = _identity()
    message = _message("work.request", uuid4(), requestId=str(uuid4()))
    delivery = _prepare(work, identity, message)
    work._receipt(cast(Any, harness.database), identity, rfc8785.dumps(message), delivery=delivery)
    monkeypatch.setattr(work, "_membership", lambda sender: None)
    monkeypatch.setattr(work, "_current", lambda connection, membership: None)
    harness.capture.custody = False
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        work._known_receipt(identity, message)
    # O: a pending relay that cannot publish is never returned; nothing new is written.
    (relay,) = harness.capture.relays.values()
    assert not relay.published and len(harness.database.inbox) == 1
    changed = {**message, "payload": {"requestId": str(uuid4())}}
    with pytest.raises(ServiceFault, match="^conflict$"):
        work._known_receipt(identity, changed)


def test_v5_owner_receipt_read_is_denied_while_pending(
    harness: _Harness, work: WorkStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(delivery_module, "require_schema", lambda *args, **kwargs: None)
    identity = _identity()
    message = _message("work.request", uuid4(), requestId=str(uuid4()))
    delivery = _prepare(work, identity, message)
    receipt = work._receipt(
        cast(Any, harness.database), identity, rfc8785.dumps(message), delivery=delivery
    )
    command = UUID(message["messageId"])
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        harness.delivery.read_owner_receipt(identity, command)
    harness.capture.publish_scope("inbox", UUID(receipt["receiptId"]))
    assert harness.delivery.read_owner_receipt(identity, command) == receipt


def test_v5_provider_acceptance_requires_the_published_inbox_receipt(
    harness: _Harness, work: WorkStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = _identity()
    sender = uuid4()
    message = _message("work.request", sender, requestId=str(uuid4()))
    delivery = _prepare(work, identity, message)
    work._receipt(cast(Any, harness.database), identity, rfc8785.dumps(message), delivery=delivery)
    reached: list[str] = []
    row = {
        "decision": {"decision": "pending"},
        "principal_id": identity.principal_id,
        "message_sha256": _digest(message),
    }
    work.fence = cast(Any, lambda connection, generation: 1)
    monkeypatch.setattr(work_module, "require_work_profile", lambda *args: None)
    monkeypatch.setattr(work, "_load", lambda connection, sender, request: row)
    monkeypatch.setattr(work, "_advance", lambda connection, row: None)
    monkeypatch.setattr(work, "require_capacity_accounting", lambda connection: None)
    monkeypatch.setattr(work_module, "require_first_bound", lambda *args: None)
    monkeypatch.setattr(work_module, "require_record", lambda *args: reached.append("record"))
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        work._process_acceptance(sender, uuid4(), None)
    assert reached == []


def test_v4_receive_publishes_the_receipt_terminal_before_acknowledgement(
    harness: _Harness, work: WorkStore, monkeypatch: pytest.MonkeyPatch
) -> None:
    identity = _identity()
    message = _message("work.withdraw", uuid4(), requestId=str(uuid4()))
    delivery = _prepare(work, identity, message)
    receipt = work._stop_receipt(
        cast(Any, harness.database),
        identity,
        rfc8785.dumps(message),
        capture_gap=False,
        delivery=delivery,
    )
    monkeypatch.setattr(work, "_receive", lambda identity, content, receipt_ref: receipt)
    work._capacity_subject = uuid4()
    work.accounting = cast(
        Any, SimpleNamespace(publish_scope=lambda *args: None, publish=lambda *args: None)
    )
    monkeypatch.setattr(work_module, "publish_records", lambda *args: None)
    monkeypatch.setattr(work_module, "require_first_bound", lambda *args: None)
    harness.store.child = SimpleNamespace(
        publish_scope=lambda *args: None, require=lambda *args: None
    )
    harness.capture.custody = False
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        work.receive(identity, rfc8785.dumps(message), None)
    harness.capture.custody = True
    harness.log.clear()
    assert work.receive(identity, rfc8785.dumps(message), None) == receipt
    assert harness.log == ["publish", "require"]
