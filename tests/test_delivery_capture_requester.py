"""Guard direct requester and disclosure sends (ticket 48 WP4: Q1-Q5, X4, X5 send part).

These sends bypass the coordinator outbox. Tickets 45 and 46 already capture
their claims and stop intents, and ticket 48 adds no record for them (matrix
decision 11). The rows here are guards over those records:

* Q1: a requester ``work.request`` leaves only after the published N1
  ``dispatch_claimed`` terminal. A lost 202 reply or an invalid response
  leaves the attempt spent and ``uncertain``. A claimed but unsent request is
  never resent (decision 18, resolving O-1), not even after custody returns.
* Q2: a disclosure send whose transport outcome is ``unknown`` stays
  ``uncertain``; no projection reads it as ``not_sent``.
* Q3/Q4: a delegated child or root stop message leaves only after its N5/N4
  stop intent is published. A lost reply keeps the child and root state, and
  a resend reuses the same persisted ``messageId`` (deduplicated by V4).
* Q5/X5: a missing acknowledgement (lost reply, ``{}`` stop response, gap,
  removed payload) never proves non-delivery, never refunds an attempt and
  never settles a stop. Only an authenticated provider decision or task read
  resolves it.

The requester is driven through its owner methods with the ticket 46 harness
(``tests.test_child_capture_requester``) and a real :class:`WorkClient` over
an in-memory HTTPS transport, so every request that leaves is counted. The
stop trackers run with the real :class:`ChildCapture` over the in-memory relay
table of ``tests.test_child_capture_review_fixes``. Installed PostgreSQL cases
are in ``tests/integration/test_recovery_delivery_requester_postgres.py``.
"""

from __future__ import annotations

import copy
import hashlib
import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import httpx2
import pytest
import rfc8785
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity import ServiceTokenClient
from mycelial.services import recovery_child_changes as child_module
from mycelial.services import requester as requester_module
from mycelial.services import retention as retention_module
from mycelial.services.disclosure_broker import InlineDisclosureStream
from mycelial.services.goal_work import GOAL_WORK_FAMILY, GoalWorkStore, GoalWorkTracker
from mycelial.services.recovery_action_change_base import action_change_id
from mycelial.services.recovery_child_change_types import AttemptState
from mycelial.services.recovery_child_changes import ChildCapture
from mycelial.services.recovery_delivery_change_types import (
    InboxReceiptState,
    QueueFacts,
    queue_delta,
)
from mycelial.services.recovery_disclosure_change_types import DisclosureActionChangePlan
from mycelial.services.requester import WorkPeer, WorkRequester
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body
from mycelial.services.work import digest, timestamp
from mycelial.services.work_client import WorkClient
from mycelial.work import disclosure_content
from tests.test_child_capture_requester import (
    FakeActions,
    FakeBroker,
    FakeChild,
    FakeDatabase,
    Peer,
    _decision,
    _requester,
    _rows,
)
from tests.test_child_capture_review_fixes import (
    DIGEST,
    _Custodian,
    _Database,
    _delegation,
    _Harness,
    _parent,
    _Pool,
    _Result,
    _validate,
)

pytestmark = pytest.mark.acceptance("A55", "A77", "A82")

LOST_REPLY = "lost_reply"
EMPTY_RECEIPT = "empty_receipt"
WRONG_DIGEST = "wrong_digest"
WRONG_COMMAND = "wrong_command"
RECORDED = "recorded"


def _now(offset: int = 0) -> str:
    return timestamp(datetime.now(UTC).replace(microsecond=0) + timedelta(seconds=offset))


# -- Real WorkClient over a counting in-memory HTTPS transport ----------------------


@pytest.fixture(scope="module")
def keys() -> tuple[RSAKey, ECKey]:
    """Generate one synthetic client key pair per module; no real credential is used."""
    return RSAKey.generate_key(2048, parameters={"kid": "1"}), ECKey.generate_key("P-256")


@dataclass
class Provider:
    """Script the recipient's reply to each delivery and count what actually left.

    ``posts`` holds the decoded body of every ``POST .../messages`` the
    transport saw. A ``lost_reply`` behaves like a provider that recorded the
    message (its V2 receipt exists) and a reply that never reached the sender.
    """

    agent: UUID
    replies: list[str]
    posts: list[dict[str, Any]] = field(default_factory=list)
    receipts: list[dict[str, Any]] = field(default_factory=list)
    on_post: Callable[[], None] | None = None

    def respond(self, call: httpx2.Request) -> httpx2.Response:
        if call.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        assert call.method == "POST" and call.url.path == f"/v1/agents/{self.agent}/messages"
        body = decode_body(call.content)
        self.posts.append(body)
        if self.on_post is not None:
            self.on_post()
        # The recipient digests the canonical decoded body, as DeliveryStore does.
        receipt = {
            "receiptId": str(uuid4()),
            "commandId": body["messageId"],
            "bodySha256": hashlib.sha256(rfc8785.dumps(body)).hexdigest(),
            "recordedAt": _now(),
            "state": "recorded",
            "statusPath": f"/v1/agents/{self.agent}/receipts/{body['messageId']}",
        }
        self.receipts.append(receipt)
        reply = self.replies.pop(0) if self.replies else RECORDED
        if reply == LOST_REPLY:
            raise httpx2.ReadTimeout("reply lost after the provider recorded the message")
        if reply == EMPTY_RECEIPT:
            return httpx2.Response(202, json={})
        if reply == WRONG_DIGEST:
            return httpx2.Response(202, json=receipt | {"bodySha256": "b" * 64})
        if reply == WRONG_COMMAND:
            return httpx2.Response(202, json=receipt | {"commandId": str(uuid4())})
        return httpx2.Response(202, json=receipt)


@pytest.fixture
def work_client(
    keys: tuple[RSAKey, ECKey],
) -> Iterator[Callable[[UUID, UUID, Provider], WorkClient]]:
    """Build real WorkClients bound to one requester and provider; close them afterwards."""
    opened: list[tuple[WorkClient, ServiceTokenClient]] = []

    def build(requester: UUID, provider: UUID, peer: Provider) -> WorkClient:
        transport = httpx2.MockTransport(peer.respond)
        session = ServiceTokenClient(
            "requester", "https://identity.test/token", keys[0], keys[1], transport=transport
        )
        client = WorkClient(
            "https://provider.test/", provider, requester, session, transport=transport
        )
        opened.append((client, session))
        return client

    yield build
    for client, session in opened:
        client.close()
        session.close()


def _envelope(requester: UUID, provider: UUID, goal: UUID) -> dict[str, Any]:
    """Build one valid ``work.request`` protocol message with synthetic metadata only."""
    request: dict[str, Any] = {
        "requestId": str(uuid4()),
        "operationId": str(uuid4()),
        "rootGoalRef": {"agentId": str(requester), "goalId": str(goal)},
        "capabilityRef": {
            "providerAgentId": str(provider),
            "name": "echo",
            "version": "1",
            "sha256": "c" * 64,
        },
        "decisionMetadata": {"format": "json", "size": 10},
        "inputDelivery": {"mode": "deferred", "inputRequired": True},
        "acceptBy": _now(60),
        "inputDueBy": _now(90),
        "completeBy": _now(180),
        "requestUnitRef": {
            "authorityAgentId": str(requester),
            "goalId": str(goal),
            "allocationId": str(uuid4()),
        },
    }
    return {
        "protocolVersion": "1",
        "kind": "work.request",
        "messageId": str(uuid4()),
        "sentAt": _now(-10),
        "networkId": str(uuid4()),
        "senderAgentId": str(requester),
        "recipientAgentId": str(provider),
        "payload": request,
    }


class TransportBroker(FakeBroker):
    """Mirror ``DisclosureBroker.dispatch``'s contract over the requester's real target.

    The claim is recorded before transport I/O. Once claimed, a dispatch
    returns the recorded outcome without sending again. A target fault after
    transport was entered is ``unknown``, never ``not_sent``; ``delivered``
    means only that the local stream completed and the target returned
    (ticket 45 A7, matrix Q2). The outcome map is shared across broker
    instances, as the durable ``control.disclosure_sends`` row is.
    """

    content: bytes = b""
    outcomes: dict[UUID, str] = {}

    def __init__(self, store: Any, *args: Any, **kwargs: Any) -> None:
        super().__init__(store, *args, **kwargs)
        self.target = kwargs["target"]

    def dispatch(self, session: object, action: UUID) -> None:
        self.store.child.events.append(("dispatch", str(action)))
        if action in TransportBroker.outcomes:
            return
        TransportBroker.outcomes[action] = "unknown"
        stream = InlineDisclosureStream(TransportBroker.content, {}, lambda: None)
        entered = False
        outcome = "unknown"
        try:
            entered = True
            self.target.deliver(SimpleNamespace(), stream)
            outcome = "delivered" if stream.complete else "unknown"
        except Exception:
            outcome = "unknown" if entered else "not_sent"
        self.dispatched.append(action)
        TransportBroker.outcomes[action] = outcome


@dataclass
class RequesterCase:
    """One requester attempt bound to a real WorkClient and a counting provider."""

    requester: WorkRequester
    database: FakeDatabase
    child: FakeChild
    peer: Peer
    provider: Provider
    action: UUID

    def send(self) -> None:
        self.requester._send(
            object(),
            self.database.rows["search"],
            copy.deepcopy(self.database.rows["attempt"]),
            cast(WorkPeer, self.peer),
        )

    @property
    def record(self) -> dict[str, Any]:
        return cast(dict[str, Any], self.database.rows["attempt"]["record"])

    @property
    def search(self) -> dict[str, Any]:
        return cast(dict[str, Any], self.database.rows["search"]["record"])


@pytest.fixture
def requester_case(
    monkeypatch: pytest.MonkeyPatch,
    work_client: Callable[[UUID, UUID, Provider], WorkClient],
) -> Callable[..., RequesterCase]:
    """Bind the ticket 46 requester harness to a real WorkClient and transport broker."""

    def build(
        replies: list[str] | None = None,
        decisions: list[Any] | None = None,
        *,
        child: FakeChild | None = None,
        actions: FakeActions | None = None,
        state: str = "prepared",
        used: int = 0,
    ) -> RequesterCase:
        search, attempt = _rows(state=state, used=used)
        agent = uuid4()
        message = _envelope(agent, attempt["provider_id"], attempt["goal_id"])
        attempt["message"] = message
        attempt["record"]["messageSha256"] = digest(message)
        capture = child or FakeChild()
        requester, database, _, peer = _requester(
            monkeypatch,
            search,
            attempt,
            child=capture,
            replies=list(decisions or []),
            actions=actions,
        )
        # Every request that leaves is recorded in the child event log, so its
        # position relative to N1's publication is checked directly.
        provider = Provider(
            attempt["provider_id"],
            list(replies or []),
            on_post=lambda: capture.events.append(("post", "work.request")),
        )
        client = work_client(agent, attempt["provider_id"], provider)
        peer.work.deliver = client.deliver
        TransportBroker.content = rfc8785.dumps(disclosure_content(message))
        TransportBroker.outcomes = {}
        monkeypatch.setattr(requester_module, "DisclosureBroker", TransportBroker)
        return RequesterCase(requester, database, capture, peer, provider, attempt["action_id"])

    return build


def _operations(child: FakeChild) -> list[str]:
    return [str(plan.operation) for plan, _ in child.relays.values()]


# -- Q1: requester work.request send --------------------------------------------------


@pytest.mark.parametrize("reply", [LOST_REPLY, EMPTY_RECEIPT, WRONG_DIGEST, WRONG_COMMAND])
def test_unacknowledged_request_stays_spent_uncertain_and_is_never_resent(
    requester_case: Callable[..., RequesterCase], reply: str
) -> None:
    """Q1 N/R, X5: a lost or invalid 202 reply is not evidence that nothing was delivered."""
    case = requester_case(
        [reply],
        [ServiceFault("temporarily_unavailable"), ServiceFault("temporarily_unavailable")],
    )
    case.send()
    # The request left exactly once, and only after N1's signed terminal.
    assert len(case.provider.posts) == 1
    kinds = [event for event, _ in case.child.events]
    assert kinds.index("publish") < kinds.index("post")
    assert TransportBroker.outcomes[case.action] == "unknown"
    # The attempt is spent and charged; nothing derives "not delivered".
    assert case.record["state"] == "uncertain" and case.record["attemptCharged"] is True
    assert "claimId" in case.record and case.search["attemptsUsed"] == 1
    # A restart re-enters through advance: the claimed attempt is never sent again.
    for _ in range(2):
        view = case.requester.advance(object())
        assert view["state"] == "uncertain" and view["attemptsUsed"] == 1
    assert len(case.provider.posts) == 1
    assert _operations(case.child).count("dispatch_claimed") == 1


def test_validated_receipt_binds_the_claimed_message_and_is_not_acceptance(
    requester_case: Callable[..., RequesterCase],
) -> None:
    """Q1/Q5: the provider's V2 receipt digests the exact claimed message; it decides nothing."""
    case = requester_case([RECORDED], [_decision("pending", 1)])
    case.send()
    ((posted,),) = [case.provider.posts]
    (receipt,) = case.provider.receipts
    (claimed,) = [
        state for plan, state in case.child.relays.values() if plan.operation == "dispatch_claimed"
    ]
    assert isinstance(claimed, AttemptState)
    # Requester row, N1 capsule, recipient receipt and the V2 inbox capsule bind
    # one message digest.
    assert receipt["bodySha256"] == case.record["messageSha256"] == claimed.messageSha256
    assert TransportBroker.outcomes[case.action] == "delivered"
    inbox = InboxReceiptState(
        receiptId=receipt["receiptId"],
        principalId=str(uuid4()),
        channel="message",
        senderAgentId=posted["senderAgentId"],
        messageId=posted["messageId"],
        messageKind="work.request",
        bodySha256=receipt["bodySha256"],
        receiptSequence=1,
        receivedAt=receipt["recordedAt"],
        historyDeleteBy=_now(3600),
        state="processed",
        safety=False,
        queue=QueueFacts(
            queue="inbox", delta=queue_delta("message_received"), totalAfter=0, publisherAfter=0
        ),
    )
    assert inbox.bodySha256 == claimed.messageSha256 and inbox.messageId == posted["messageId"]
    # Decision 11: the validated receipt is discarded; it creates no record and
    # leaves the attempt uncertain until the provider's decision read.
    assert case.record["state"] == "uncertain"
    assert _operations(case.child) == ["dispatch_claimed"]
    view = case.requester.advance(object())
    assert view["state"] == "uncertain" and len(case.provider.posts) == 1


def test_claimed_but_unpublished_request_is_never_sent_even_after_custody_returns(
    requester_case: Callable[..., RequesterCase],
) -> None:
    """Q1 O/S, X4, decision 18: a spent claim whose send never happened is not resumed."""
    child = FakeChild()
    child.publish_down = True
    case = requester_case(
        [RECORDED],
        [ServiceFault("not_found", 404), ServiceFault("not_found", 404)],
        child=child,
    )
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        case.send()
    # The claim committed (the attempt is spent), but nothing left this agent.
    assert case.provider.posts == [] and case.record["state"] == "uncertain"
    assert case.search["attemptsUsed"] == 1 and case.record["attemptCharged"] is True
    child.publish_down = False
    for _ in range(2):
        view = case.requester.advance(object())
        # The resume publishes N1, but the claimed attempt is never dispatched.
        assert view["state"] == "uncertain" and view["attemptsUsed"] == 1
    assert case.provider.posts == []
    assert child.published == set(child.relays)
    assert _operations(child).count("dispatch_claimed") == 1


def test_custody_outage_before_the_claim_sends_nothing(
    requester_case: Callable[..., RequesterCase],
) -> None:
    """Q1 O: an ordinary N1 claim is refused while custody is down; no request leaves."""
    child = FakeChild()
    child.unavailable = True
    case = requester_case([RECORDED], child=child)
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        case.send()
    assert case.provider.posts == [] and "claimId" not in case.record
    assert case.search["attemptsUsed"] == 0
    child.unavailable = False
    case.send()
    assert len(case.provider.posts) == 1


def test_interrupted_claim_sql_sends_nothing_and_the_exact_retry_sends_once(
    requester_case: Callable[..., RequesterCase],
) -> None:
    """Q1 S/R: a rolled-back claim leaves nothing spent; the retry reuses the same intent."""
    case = requester_case([RECORDED])
    save = case.requester._save
    calls = {"count": 0}

    def interrupted(connection: Any, row: dict[str, Any], *, attempt: bool = False) -> None:
        calls["count"] += 1
        if calls["count"] == 1:
            raise ServiceFault("storage_unavailable")
        save(connection, row, attempt=attempt)

    case.requester._save = interrupted  # type: ignore[method-assign]
    with pytest.raises(ServiceFault, match="^storage_unavailable$"):
        case.send()
    assert case.provider.posts == [] and "claimId" not in case.record
    (intent,) = case.child.intents.values()
    case.send()
    assert len(case.provider.posts) == 1
    assert isinstance(intent.proposal, AttemptState)
    assert case.record["claimId"] == intent.proposal.claimId


def test_only_an_authenticated_decision_resolves_an_unacknowledged_request(
    requester_case: Callable[..., RequesterCase],
) -> None:
    """Q5: after a lost reply only the provider's decision read settles or refunds."""
    case = requester_case(
        [LOST_REPLY],
        [_decision("pending", 1), _decision("expired", 2, decidedAt=_now())],
    )
    case.send()
    assert case.requester.advance(object())["state"] == "uncertain"
    assert case.search["attemptsUsed"] == 1
    view = case.requester.advance(object())
    # The authenticated negative decision, not the missing receipt, refunds.
    assert view["attemptsUsed"] == 0 and case.record["state"] == "declined"
    assert len(case.provider.posts) == 1


class _AttemptConnection:
    """Answer ``WorkRequester._attempt``'s row query with a spent attempt whose body is gone."""

    def __init__(self, row: dict[str, Any]) -> None:
        self.row = row

    def execute(self, statement: Any, values: dict[str, Any]) -> Any:
        assert "payload.work_attempts" in str(statement)
        return SimpleNamespace(mappings=lambda: SimpleNamespace(one_or_none=lambda: self.row))


def test_restored_spent_attempt_without_its_payload_is_never_sent_or_refunded(
    monkeypatch: pytest.MonkeyPatch, requester_case: Callable[..., RequesterCase]
) -> None:
    """X4 L, X5: a spent claim whose request body is gone is denied, never resent or refunded.

    The owner's ``_attempt`` read refuses the row with ``content_expired`` once
    the payload is removed (retention) or absent (restored quarantined work).
    ``advance`` therefore never reaches the send, the decision or the refund.
    """
    case = requester_case(
        [RECORDED],
        [_decision("declined", 3, decidedAt=_now(), decline={"code": "busy"})],
        state="uncertain",
        used=1,
    )
    attempt = case.database.rows["attempt"]
    removed = {**attempt, "message": None, "created_at": None, "history_delete_by": None}
    monkeypatch.setattr(requester_module, "require_record", lambda *args, **kwargs: None)
    monkeypatch.setattr(requester_module, "require_history", lambda *args, **kwargs: None)
    owner = object.__new__(WorkRequester)
    owner.store = SimpleNamespace(settings=SimpleNamespace(history_retention_seconds=60))  # type: ignore[assignment]
    connection = cast(Any, _AttemptConnection(removed | {"source_id": uuid4()}))
    with pytest.raises(ServiceFault, match="^content_expired$"):
        owner._attempt(connection, case.action)

    def expired(connection: Any, action: UUID) -> dict[str, Any]:
        raise ServiceFault("content_expired", 410)

    case.requester._attempt = expired  # type: ignore[method-assign]
    before = copy.deepcopy(case.database.rows)
    with pytest.raises(ServiceFault, match="^content_expired$"):
        case.requester.advance(object())
    assert case.database.rows == before
    assert case.provider.posts == [] and case.child.relays == {}
    assert case.peer.replies, "the provider decision was never read"


def test_spent_attempt_projection_keeps_the_charge_and_the_uncertain_state(
    requester_case: Callable[..., RequesterCase],
) -> None:
    """X4: the closed facts a restore reads keep the claim spent and its outcome unknown."""
    case = requester_case([LOST_REPLY])
    case.send()
    state = WorkRequester._attempt_state(
        case.database.rows["search"], case.database.rows["attempt"]
    )
    assert state.state == "uncertain" and state.attemptCharged
    assert state.claimId == case.record["claimId"] and state.decision is None
    assert state.search.attemptsUsed == 1


# -- Q2: disclosure send outcome ------------------------------------------------------


def _disclosure_plan(state: str, outcome: str) -> DisclosureActionChangePlan:
    action = uuid4()
    return DisclosureActionChangePlan(
        changeId=str(action_change_id(action, "disclosure_send_observed", 2)),
        subjectId=str(action),
        requestSha256=DIGEST,
        beforeSha256=DIGEST,
        occurredAt=_now(),
        revision=2,
        family="disclosure_sends",
        operation="disclosure_send_observed",
        actionId=str(action),
        transferId=str(uuid4()),
        senderId=str(uuid4()),
        recipientId=str(uuid4()),
        artifactId=str(uuid4()),
        policyActivationId=str(uuid4()),
        policyRevision=1,
        policySha256=DIGEST,
        expiresAt=_now(300),
        decisionsSha256=DIGEST,
        state=cast(Any, state),
        claimId=str(uuid4()),
        outcome=cast(Any, outcome),
    )


@pytest.mark.parametrize(
    ("state", "outcome", "valid"),
    [
        ("uncertain", "unknown", True),
        ("settled", "delivered", True),
        ("settled", "not_sent", True),
        ("settled", "unknown", False),
        ("uncertain", "not_sent", False),
        ("uncertain", "delivered", False),
    ],
)
def test_an_unknown_disclosure_outcome_is_always_uncertain(
    state: str, outcome: str, valid: bool
) -> None:
    """Q2: an ``unknown`` observation can never be recorded as a settled send."""
    if valid:
        assert _disclosure_plan(state, outcome).outcome == outcome
    else:
        with pytest.raises(ValueError, match="disclosure_action_invalid_outcome"):
            _disclosure_plan(state, outcome)


def test_deletion_report_counts_an_unknown_disclosure_as_a_possible_remote_copy() -> None:
    """Q2/X5: the only projection of the outcome treats ``unknown`` as possibly delivered.

    ``RetentionStore._observe`` reports ``remoteCopies="not_sent"`` only when
    no claimed send exists whose outcome differs from ``not_sent``. The
    predicate runs in PostgreSQL, so this source guard pins its text: an
    ``unknown`` (or ``delivered``) send always yields ``unconfirmed``.
    """
    import inspect

    source = " ".join(inspect.getsource(retention_module).split())
    assert (
        "control.disclosure_sends WHERE artifact_id=:id AND state IN ('uncertain','settled') "
        "AND outcome IS DISTINCT FROM 'not_sent'" in source.replace('" "', "")
    )
    assert 'remoteCopies="unconfirmed" if shared else "not_sent"' in source


def test_the_requester_dispatch_never_reads_the_disclosure_outcome(
    requester_case: Callable[..., RequesterCase],
) -> None:
    """Q2/Q5: whatever the broker records, the attempt itself stays uncertain."""
    for reply in (RECORDED, LOST_REPLY):
        case = requester_case([reply])
        case.send()
        assert case.record["state"] == "uncertain"
        assert TransportBroker.outcomes[case.action] in {"delivered", "unknown"}


# -- Real ChildCapture harness for the stop trackers ---------------------------------


def _capture(monkeypatch: pytest.MonkeyPatch, database: _Database) -> _Harness:
    """Wire the real ChildCapture to an in-memory relay table and custodian."""
    custodian = _Custodian()
    settings = SimpleNamespace(
        kind="agent",
        recovery_journal_profile="/unused/child-profile.json",
        instance_id=str(uuid4()),
        network_id=str(uuid4()),
    )
    pool = _Pool(database)
    store = SimpleNamespace(settings=settings, pools=SimpleNamespace(control=pool, ordinary=pool))
    capture = ChildCapture(cast(Any, store))
    profile = SimpleNamespace(
        path=Path("/unused/child-profile.json"),
        digest=DIGEST,
        transaction=lambda plan: str(uuid5(NAMESPACE_URL, plan.changeId)),
    )
    monkeypatch.setattr(capture, "_profile", lambda connection, enroll=False: profile)
    monkeypatch.setattr(capture, "_validate_relay", _validate)
    monkeypatch.setattr(child_module, "JournalClient", custodian)
    monkeypatch.setattr("mycelial.services.store.charge", lambda *args, **kwargs: None)
    store.child = capture
    return _Harness(database, custodian, store, capture)


@dataclass
class StopPeer:
    """A pinned provider for stop messages whose replies are scripted.

    ``published`` records, for each delivery, whether the stop intent of the
    row had terminal proof (all relays of the family/subject published and no
    gap) at the moment the message left.
    """

    harness: _Harness
    family: str
    subject: UUID
    faults: list[ServiceFault | None]
    decision: dict[str, Any]
    task_fault: ServiceFault | None = None
    delivered: list[dict[str, Any]] = field(default_factory=list)
    published: list[bool] = field(default_factory=list)
    requests: int = 0
    requester: Any = None
    provider: Any = None

    def deliver(self, message: dict[str, Any]) -> dict[str, Any]:
        database = self.harness.database
        rows = [
            row
            for row in database.relays
            if row["family"] == self.family and row["subject"] == str(self.subject)
        ]
        gapped = (self.family, str(self.subject)) in database.gaps
        self.published.append(
            bool(rows) and not gapped and all(row["terminal_receipt"] for row in rows)
        )
        self.delivered.append(copy.deepcopy(message))
        fault = self.faults.pop(0) if self.faults else None
        if fault is not None:
            raise fault
        return {"receiptId": str(uuid4())}

    def request(self, request: Any) -> dict[str, Any]:
        self.requests += 1
        if isinstance(self.decision, ServiceFault):
            raise self.decision
        return self.decision

    def task(self, task: Any) -> dict[str, Any]:
        raise self.task_fault or ServiceFault("temporarily_unavailable")


# -- Q3: delegated child stop messages -----------------------------------------------


def _child(
    monkeypatch: pytest.MonkeyPatch,
    record: dict[str, Any],
    faults: list[ServiceFault | None],
    decision: Any,
) -> tuple[_Harness, Any, UUID, UUID, StopPeer]:
    harness = _capture(monkeypatch, _Database())
    tracker, work, parent, action = _delegation(harness, record)
    (provider,) = work.remote
    peer = StopPeer(harness, "work_attempts", action, faults, decision)
    work.remote[provider] = peer
    return harness, tracker, parent, action, peer


def _child_record(harness: _Harness, action: UUID) -> dict[str, Any]:
    return cast(dict[str, Any], harness.database.attempts[str(action)]["record"])


@pytest.mark.parametrize(
    "fault",
    [ServiceFault("temporarily_unavailable"), ServiceFault("invalid_service_response")],
    ids=[LOST_REPLY, EMPTY_RECEIPT],
)
def test_child_stop_lost_reply_keeps_the_child_state_and_resends_the_same_message(
    monkeypatch: pytest.MonkeyPatch, fault: ServiceFault
) -> None:
    """Q3 N/R, X5: no stop reply (lost, or the ``{}`` outage receipt) settles nothing."""
    harness, tracker, parent, action, peer = _child(
        monkeypatch,
        {"state": "uncertain", "claimId": str(uuid4())},
        [fault],
        {"decision": "declined"},
    )
    with pytest.raises(ServiceFault, match=f"^{fault.code}$"):
        tracker.reconcile(parent, action)
    record = _child_record(harness, action)
    (sent,) = peer.delivered
    assert sent["kind"] == "work.withdraw" and record["stopMessage"] == sent
    # The N5 stop intent was published before the message left (Q3 guard).
    assert peer.published == [True]
    # Nothing was observed: no child state, no S1 record, the parent stays open.
    assert "childState" not in record and peer.requests == 0
    operations = [row["capsule"]["plan"]["operation"] for row in harness.database.relays]
    assert operations == ["child_stop_intent"]
    assert _parent(harness, parent)["childrenStopState"] == "unconfirmed"
    # The next pass resends the persisted message; the provider deduplicates it (V4).
    tracker.reconcile(parent, action)
    assert [message["messageId"] for message in peer.delivered] == [sent["messageId"]] * 2
    # Only the authenticated provider decision settles the child.
    assert _child_record(harness, action)["childState"] == "never_accepted"
    assert _parent(harness, parent)["childrenStopState"] == "confirmed"


def test_child_stop_delivered_without_a_decision_stays_uncertain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Q5: a delivered stop with no provider answer is not a stopped child."""
    harness, tracker, parent, action, peer = _child(
        monkeypatch,
        {"state": "uncertain", "claimId": str(uuid4())},
        [None],
        cast(Any, ServiceFault("temporarily_unavailable")),
    )
    with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
        tracker.reconcile(parent, action)
    assert len(peer.delivered) == 1 and peer.requests == 1
    assert "childState" not in _child_record(harness, action)
    assert _parent(harness, parent)["childrenStopState"] == "unconfirmed"


def test_child_cancel_lost_reply_resends_the_same_cancel(monkeypatch: pytest.MonkeyPatch) -> None:
    """Q3 R: an accepted child's persisted ``task.cancel`` keeps one ``messageId``."""
    task_ref = {"agentId": str(uuid4()), "taskId": str(uuid4())}
    harness, tracker, parent, action, peer = _child(
        monkeypatch,
        {"state": "uncertain", "claimId": str(uuid4()), "terms": {}},
        [None, ServiceFault("temporarily_unavailable")],
        {"decision": "accepted", "acceptedTerms": {}, "taskRef": task_ref},
    )
    with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
        tracker.reconcile(parent, action)
    withdraw, cancel = peer.delivered
    assert (withdraw["kind"], cancel["kind"]) == ("work.withdraw", "task.cancel")
    assert peer.published == [True, True]
    record = _child_record(harness, action)
    assert record["stopMessage"] == cancel and "childState" not in record
    with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
        tracker.reconcile(parent, action)
    resent = [message for message in peer.delivered[2:] if message["kind"] == "task.cancel"]
    assert resent and {message["messageId"] for message in resent} == {cancel["messageId"]}
    assert "childState" not in _child_record(harness, action)


def test_child_stop_intent_gap_denies_the_send_during_and_after_an_outage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Q3 O, X5: the mandatory stop intent commits with a gap; the message never leaves."""
    harness, tracker, parent, action, peer = _child(
        monkeypatch,
        {"state": "uncertain", "claimId": str(uuid4())},
        [],
        {"decision": "declined"},
    )
    harness.custodian.down = True
    with pytest.raises(ServiceFault, match="^journal_(unavailable|capture_pending)$"):
        tracker.reconcile(parent, action)
    record = _child_record(harness, action)
    assert record["stopMessage"]["kind"] == "work.withdraw"
    assert ("work_attempts", str(action)) in harness.database.gaps
    assert peer.delivered == []
    harness.custodian.down = False
    # The gap is sticky until ticket 49: the restriction stays, the send stays denied.
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        tracker.reconcile(parent, action)
    assert peer.delivered == [] and "childState" not in _child_record(harness, action)


def test_removed_child_payload_never_proves_the_root_reconciled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Q3 L, X5: missing request content cannot establish that no allocation existed."""
    harness, tracker, parent, action, peer = _child(
        monkeypatch,
        {"state": "uncertain", "claimId": str(uuid4())},
        [None],
        {"decision": "declined"},
    )
    tracker.reconcile(parent, action)
    record = _child_record(harness, action)
    assert record["childState"] == "never_accepted" and record["rootReconciled"] is False
    assert len(peer.delivered) == 1


# -- Q4: root goal_work stop messages ------------------------------------------------


# The fixed statements GoalWorkStore._write issues for the persisted stop messages.
_MESSAGE_UPDATES = (
    ("UPDATE control.goal_work SET withdraw_message=", "withdraw_message"),
    ("UPDATE control.goal_work SET cancel_message=", "cancel_message"),
)


class _GoalDatabase(_Database):
    """Add one persisted ``control.goal_work`` row to the in-memory relay table."""

    goal_work: dict[str, Any] | None = None

    def _domain_sql(self, sql: str, values: dict[str, Any]) -> _Result:
        if sql.startswith("SELECT record,withdraw_message,cancel_message"):
            return _Result(copy.deepcopy(self.goal_work))
        if sql.startswith("INSERT INTO control.goal_work"):
            self.goal_work = {
                "record": json.loads(values["record"]),
                "withdraw_message": None,
                "cancel_message": None,
                "provider_revision": None,
                "provider_sha256": None,
            }
            return _Result()
        if sql.startswith("UPDATE control.goal_work SET record"):
            assert self.goal_work is not None
            self.goal_work["record"] = json.loads(values["record"])
            return _Result()
        for prefix, column in _MESSAGE_UPDATES:
            if sql.startswith(prefix):
                assert self.goal_work is not None
                self.goal_work[column] = json.loads(values["message"])
                return _Result()
        if sql.startswith("UPDATE control.goal_work SET provider_revision"):
            assert self.goal_work is not None
            self.goal_work.update(
                provider_revision=values["revision"], provider_sha256=values["sha"]
            )
            return _Result()
        return super()._domain_sql(sql, values)


def _root(
    monkeypatch: pytest.MonkeyPatch,
    record: dict[str, Any],
    faults: list[ServiceFault | None],
    decision: Any,
) -> tuple[_Harness, GoalWorkTracker, UUID, UUID, StopPeer]:
    """Stage one claimed root attempt with a persisted goal_work row and a stop peer."""
    database = _GoalDatabase()
    harness = _capture(monkeypatch, database)
    agent = UUID(harness.store.settings.instance_id)
    action, goal, request, provider = uuid4(), uuid4(), uuid4(), uuid4()
    goal_ref = {"agentId": str(agent), "goalId": str(goal)}
    database.goal_work = {
        "record": {
            "goalRef": goal_ref,
            "requestId": str(request),
            "providerAgentId": str(provider),
            "revision": 1,
            "updatedAt": _now(-60),
            "requestState": "uncertain",
            "withdrawalState": "none",
            "cancellationState": "none",
            "cancelRequested": False,
            "availability": "unknown",
        }
        | record,
        "withdraw_message": None,
        "cancel_message": None,
        "provider_revision": None,
        "provider_sha256": None,
    }
    goals = SimpleNamespace(
        store=harness.store,
        agent=agent,
        lock=lambda connection: None,
        load=lambda connection, goal: {"record": {"goalRef": goal_ref}},
        advance=lambda connection, root: None,
    )
    work = GoalWorkStore(cast(Any, goals))
    row = {
        "action_id": action,
        "goal_id": goal,
        "request_id": request,
        "provider_id": provider,
        "message": None,
        "record": {"state": "uncertain", "claimId": str(uuid4()), "terms": {}},
        "search": {"actionId": str(action), "state": "uncertain"},
    }
    cast(Any, work)._attempt = lambda connection, g, r: copy.deepcopy(row)
    peer = StopPeer(harness, GOAL_WORK_FAMILY, action, faults, decision)
    peer.requester, peer.provider = agent, provider
    tracker = GoalWorkTracker(work, cast(Any, {provider: peer}))
    return harness, tracker, goal, request, peer


def _goal_row(harness: _Harness) -> dict[str, Any]:
    stored = cast(_GoalDatabase, harness.database).goal_work
    assert stored is not None
    return stored


@pytest.mark.parametrize(
    "fault",
    [ServiceFault("temporarily_unavailable"), ServiceFault("invalid_service_response")],
    ids=[LOST_REPLY, EMPTY_RECEIPT],
)
def test_root_withdraw_lost_reply_keeps_the_root_state_and_resends_the_same_message(
    monkeypatch: pytest.MonkeyPatch, fault: ServiceFault
) -> None:
    """Q4 N/R, X5: a lost withdraw reply never confirms the withdrawal or the request."""
    harness, tracker, goal, request, peer = _root(
        monkeypatch, {"withdrawalState": "requested"}, [fault], {"decision": "withdrawn"}
    )
    with pytest.raises(ServiceFault, match=f"^{fault.code}$"):
        tracker.reconcile(goal, request)
    (sent,) = peer.delivered
    stored = _goal_row(harness)
    assert sent["kind"] == "work.withdraw" and stored["withdraw_message"] == sent
    # The persisted withdraw message (N4 stop intent) had terminal proof first.
    assert peer.published == [True] and peer.requests == 0
    record = stored["record"]
    assert (record["requestState"], record["withdrawalState"]) == ("uncertain", "requested")
    assert record["availability"] == "unavailable"
    assert all(row["terminal_receipt"] is not None for row in harness.database.relays)
    tracker.reconcile(goal, request)
    assert [message["messageId"] for message in peer.delivered] == [sent["messageId"]] * 2
    # Only the provider's authenticated decision confirms the withdrawal.
    record = _goal_row(harness)["record"]
    assert (record["requestState"], record["withdrawalState"]) == ("withdrawn", "confirmed")


def test_root_cancel_lost_reply_stays_unconfirmed_and_resends_the_same_cancel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Q4 R, Q5: an unacknowledged ``task.cancel`` leaves the cancellation unconfirmed."""
    task = {"agentId": "", "taskId": str(uuid4())}
    harness, tracker, goal, request, peer = _root(
        monkeypatch,
        {"cancelRequested": True, "cancellationState": "requested"},
        [ServiceFault("temporarily_unavailable")],
        {},
    )
    task["agentId"] = str(peer.provider)
    peer.decision = {"decision": "accepted", "acceptedTerms": {}, "taskRef": task}
    with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
        tracker.reconcile(goal, request)
    (cancel,) = peer.delivered
    stored = _goal_row(harness)
    assert cancel["kind"] == "task.cancel" and stored["cancel_message"] == cancel
    assert peer.published == [True]
    assert stored["record"]["cancellationState"] == "unconfirmed"
    # The second pass resends the same cancel; with no task read it stays unconfirmed.
    with pytest.raises(ServiceFault, match="^temporarily_unavailable$"):
        tracker.reconcile(goal, request)
    assert [message["messageId"] for message in peer.delivered] == [cancel["messageId"]] * 2
    assert _goal_row(harness)["record"]["cancellationState"] == "unconfirmed"


def test_root_withdraw_gap_denies_the_send_during_and_after_an_outage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Q4 O, X5: the mandatory withdraw intent commits with a gap; nothing is sent."""
    harness, tracker, goal, request, peer = _root(
        monkeypatch, {"withdrawalState": "requested"}, [], {"decision": "withdrawn"}
    )
    harness.custodian.down = True
    with pytest.raises(ServiceFault, match="^journal_(unavailable|capture_pending)$"):
        tracker.reconcile(goal, request)
    assert _goal_row(harness)["withdraw_message"]["kind"] == "work.withdraw"
    assert (GOAL_WORK_FAMILY, str(_goal_action(harness))) in harness.database.gaps
    harness.custodian.down = False
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        tracker.reconcile(goal, request)
    assert peer.delivered == [] and peer.requests == 0
    # The outage never marks the provider unavailable or the withdrawal confirmed.
    record = _goal_row(harness)["record"]
    assert (record["withdrawalState"], record["availability"]) == ("requested", "unknown")


def _goal_action(harness: _Harness) -> UUID:
    subjects = {row["subject"] for row in harness.database.relays} | {
        subject for family, subject in harness.database.gaps if family == GOAL_WORK_FAMILY
    }
    (subject,) = subjects
    return UUID(subject)
