"""Wire requester child capture R1-R4, N1, N2 and the S5 history guard (ticket 46).

These tests drive the installed ``WorkRequester`` owner methods with an
in-memory store whose ``child`` capture mirrors ``ChildCapture`` semantics:
real ``ChildChangePlan`` validation, idempotent intents keyed by the stable
change ID, proposal recovery after an interruption before the owning SQL,
relays that roll back with their owning transaction and explicit publication.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Connection

from mycelial.services import requester as requester_module
from mycelial.services.recovery_action_change_base import RequesterActionChangePlan
from mycelial.services.recovery_approval_consumption_types import ApprovalConsumptionPlan
from mycelial.services.recovery_child_change_types import (
    AttemptState,
    ChildChangePlan,
    ChildState,
)
from mycelial.services.recovery_child_changes import MAX_HISTORY_SUBJECTS, PreparedChild
from mycelial.services.requester import RETRY_FRESH_FIELDS, WorkPeer, WorkRequester, WorkSearchScope
from mycelial.services.settings import ServiceFault
from mycelial.services.work import timestamp

pytestmark = pytest.mark.acceptance("A55", "A77", "A82")

PRIVATE = "provider explanation that must stay private"
# Owner helpers under test never touch the connection when the capture is faked.
NO_CONNECTION = cast(Connection, None)


def _clock(offset: int) -> str:
    return timestamp(datetime.now(UTC).replace(microsecond=0) + timedelta(seconds=offset))


class FakeChild:
    """Mirror ChildCapture: validated plans, stable intents, transactional relays."""

    def __init__(self, *, active: bool = True) -> None:
        self.on = active
        self.unavailable = False
        self.publish_down = False
        self.intents: dict[str, ChildChangePlan] = {}
        self.relays: dict[str, tuple[ChildChangePlan, ChildState]] = {}
        self.published: set[str] = set()
        self.events: list[tuple[str, str]] = []
        self.history: list[list[tuple[str, UUID]]] = []
        self.required: list[tuple[str, UUID]] = []

    def active(self, connection: Any) -> bool:
        return self.on

    def prepare(
        self,
        connection: Any,
        operation: Any,
        subject: UUID,
        key: UUID,
        before: Any,
        *,
        mandatory: bool = False,
        proposal: Any = None,
        deadline: float | None = None,
    ) -> PreparedChild | None:
        if not self.on:
            return None
        plan = ChildChangePlan(
            operation=operation,
            changeId=str(key),
            subjectId=str(subject),
            mandatory=mandatory,
            before=before,
            proposal=proposal,
        )
        if self.unavailable:
            # A non-mandatory requester change is denied while custody is down.
            raise ServiceFault("journal_unavailable")
        self._pending(plan.family, subject)
        retained = self.intents.get(plan.changeId)
        if retained is not None:
            if retained.model_dump(exclude={"proposal"}) != plan.model_dump(exclude={"proposal"}):
                raise ServiceFault("journal_conflict", 409)
            plan = retained
        else:
            self.intents[plan.changeId] = plan
        self.events.append(("prepare", operation))
        return PreparedChild(plan, None, None, False)

    def save(self, connection: Any, prepared: PreparedChild | None, after: ChildState) -> None:
        if prepared is None:
            return
        prepared.plan.validate_completion(after)
        self.relays[prepared.plan.changeId] = (prepared.plan, after)
        self.events.append(("save", prepared.plan.operation))

    def publish(self, key: UUID, *, deadline: float | None = None) -> None:
        if self.publish_down:
            raise ServiceFault("journal_unavailable")
        if str(key) in self.relays:
            self.published.add(str(key))
            self.events.append(("publish", self.relays[str(key)][0].operation))

    def publish_scope(self, family: str, subject: UUID) -> None:
        for key, (plan, _) in list(self.relays.items()):
            if plan.family == family and plan.subjectId == str(subject):
                self.publish(UUID(key))

    def _pending(self, family: str, subject: UUID) -> None:
        if any(
            plan.family == family and plan.subjectId == str(subject) and key not in self.published
            for key, (plan, _) in self.relays.items()
        ):
            raise ServiceFault("journal_capture_pending")

    def require(self, connection: Any, family: str, subject: UUID) -> None:
        self.required.append((family, subject))
        if self.on:
            self._pending(family, subject)

    def require_child_history(self, connection: Any, subjects: list[tuple[str, UUID]]) -> None:
        self.history.append(list(subjects))
        if len(subjects) > MAX_HISTORY_SUBJECTS:
            raise ServiceFault("journal_capacity_exceeded", 429)
        for family, subject in subjects:
            self._pending(family, subject)

    def states(self, operation: str) -> list[ChildState]:
        return [after for plan, after in self.relays.values() if plan.operation == operation]


class FakeDatabase:
    """Hold requester rows; a failed transaction restores rows and child relays."""

    def __init__(self, child: FakeChild) -> None:
        self.child = child
        self.rows: dict[str, Any] = {}

    @contextmanager
    def begin(self) -> Iterator[Any]:
        saved = copy.deepcopy(self.rows)
        relays = dict(self.child.relays)
        try:
            yield SimpleNamespace()
        except BaseException:
            self.rows = saved
            self.child.relays = relays
            raise


class FakeBroker:
    """Record that the HTTPS send runs only after N1's terminal is published."""

    instances: list[FakeBroker] = []

    def __init__(self, store: Any, *args: Any, **kwargs: Any) -> None:
        self.store = store
        self.dispatched: list[UUID] = []
        FakeBroker.instances.append(self)

    def prepare(self, *args: Any, **kwargs: Any) -> Any:
        return SimpleNamespace(binding={}, decisions=[])

    def dispatch(self, session: object, action: UUID) -> None:
        self.store.child.events.append(("dispatch", str(action)))
        self.dispatched.append(action)


class FakeApprovals:
    def __init__(self) -> None:
        self.consumed: list[tuple[UUID, UUID]] = []
        self.observed: list[tuple[ApprovalConsumptionPlan, UUID]] = []

    def consume(self, connection: Any, approval: UUID, binding: Any, claim: UUID, **_: Any) -> None:
        self.consumed.append((approval, claim))

    def consumption_plan(
        self, connection: Any, approval: UUID, binding: Any, **_: Any
    ) -> ApprovalConsumptionPlan:
        return ApprovalConsumptionPlan(
            approvalId=str(approval),
            bindingSha256="b" * 64,
            beforeRevision=1,
            afterRevision=2,
            beforeRecordSha256="d" * 64,
            grantedAt=_clock(-30),
            expiresAt=_clock(300),
        )

    def observe_consumption(
        self, connection: Any, plan: ApprovalConsumptionPlan, claim: UUID
    ) -> ApprovalConsumptionPlan:
        self.observed.append((plan, claim))
        return plan


class FakeActions:
    """Mirror ticket 45's action capture for the requester claim: stable plans, records."""

    def __init__(self, *, active: bool = False) -> None:
        self.on = active
        self.plans: dict[str, RequesterActionChangePlan] = {}
        self.recorded: list[tuple[RequesterActionChangePlan, str, Any]] = []

    def active(self, connection: Any) -> bool:
        return self.on

    def prepare(self, connection: Any, plan: RequesterActionChangePlan) -> Any:
        # An exact retry adopts the original planned clock, as ActionChanges does.
        original = self.plans.setdefault(plan.changeId, plan)
        if original.retry_binding() != plan.retry_binding():
            raise ServiceFault("journal_conflict", 409)
        return SimpleNamespace(plan=original)

    def record(self, connection: Any, prepared: Any, after: str, *, approval: Any = None) -> None:
        self.recorded.append((prepared.plan, after, approval))


def _rows(
    *, state: str = "prepared", approval: bool = False, used: int = 0, old: bool = False
) -> tuple[dict[str, Any], dict[str, Any]]:
    action, request, provider = uuid4(), uuid4(), uuid4()
    goal, operation = uuid4(), uuid4()
    record: dict[str, Any] = {
        "state": state,
        "messageSha256": "a" * 64,
        "policyActivationId": str(uuid4()),
        "policyRevision": 3,
        "policyRef": {"name": "policy"},
        "terms": {"requestId": str(request)},
    }
    if approval:
        record["approvalId"] = str(uuid4())
    if state != "prepared":
        record.update(claimId=str(uuid4()), dispatchedAt=_clock(-5), attemptCharged=True)
    attempt = {
        "action_id": action,
        "request_id": request,
        "provider_id": provider,
        "goal_id": goal,
        "operation_id": operation,
        "record": record,
        "message": {
            "sentAt": _clock(-40 * 86400 if old else -10),
            "payload": {
                "rootGoalRef": {"agentId": str(uuid4()), "goalId": str(goal)},
                "requestUnitRef": {"allocationId": str(uuid4())},
                "inputDelivery": {"mode": "inline"},
                "acceptBy": _clock(60),
                "capabilityRef": {"name": "echo", "sha256": "c" * 64},
            },
        },
        "contract": {},
    }
    search = {
        "goal_id": goal,
        "operation_id": operation,
        "scope_id": uuid4(),
        "artifact_id": uuid4(),
        "name": "echo",
        "record": {
            "state": "pending",
            "principalId": str(uuid4()),
            "actionId": str(action),
            "candidateCount": 1,
            "requestCount": 1,
            "triedProviders": [str(provider)],
            "attemptsUsed": used,
            "startedAt": _clock(-10),
            "acceptBy": _clock(60),
            "inputDueBy": _clock(90),
            "completeBy": _clock(180),
        },
    }
    return search, attempt


class Peer:
    """A pinned provider peer whose decision replies are scripted."""

    def __init__(self, replies: list[Any]) -> None:
        self.replies = replies
        self.work = SimpleNamespace(request=self._request)
        self.disclosures = SimpleNamespace(offer=lambda _: {"receiptId": str(uuid4())})

    def _request(self, request: UUID) -> dict[str, Any]:
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return dict(reply, requestId=str(request))


def _requester(
    monkeypatch: pytest.MonkeyPatch,
    search: dict[str, Any],
    attempt: dict[str, Any],
    *,
    child: FakeChild,
    replies: list[Any] | None = None,
    actions: FakeActions | None = None,
) -> tuple[WorkRequester, FakeDatabase, FakeApprovals, Peer]:
    """Bind an owner instance to fake rows; only child wiring and ordering are real."""
    database = FakeDatabase(child)
    database.rows.update(search=search, attempt=attempt)
    approvals = FakeApprovals()
    peer = Peer(replies or [])
    requester = object.__new__(WorkRequester)
    requester.store = SimpleNamespace(  # type: ignore[assignment]
        child=child,
        actions=actions or FakeActions(),
        pools=SimpleNamespace(ordinary=database),
        settings=SimpleNamespace(instance_id=str(uuid4())),
    )
    requester.approvals = approvals  # type: ignore[assignment]
    requester.peers = {attempt["provider_id"]: peer}  # type: ignore[assignment]
    requester.originals = {}  # type: ignore[assignment]
    requester.authority = None  # type: ignore[assignment]
    scope = SimpleNamespace(goal_id=search["goal_id"], operation_id=search["operation_id"])
    values: dict[str, Any] = {
        "_scope": lambda connection, session, **_: scope,
        "_load": lambda connection, scope: copy.deepcopy(database.rows["search"]),
        "_attempt": lambda connection, action: copy.deepcopy(database.rows["attempt"]),
        "_guard": lambda *args, **kwargs: None,
        "_child_history": lambda connection, scope: child.require_child_history(
            connection, [("work_attempts", attempt["action_id"])]
        ),
        "_resume_child": lambda session: child.publish_scope("work_attempts", attempt["action_id"]),
        "_limits": lambda connection, scope: {
            "additionalExecutionAttempts": 2,
            "approvalSeconds": 60,
        },
        "_binding": lambda row: {"actionId": str(row["action_id"])},
    }
    for name, value in values.items():
        setattr(requester, name, value)

    def save(connection: Any, row: dict[str, Any], *, attempt: bool = False) -> None:
        database.rows["attempt" if attempt else "search"] = copy.deepcopy(row)

    requester._save = save  # type: ignore[method-assign]
    FakeBroker.instances.clear()
    monkeypatch.setattr(requester_module, "DisclosureBroker", FakeBroker)
    monkeypatch.setattr(requester_module, "check_disk", lambda *args, **kwargs: None)
    monkeypatch.setattr(requester_module, "publish_first_bounds", lambda store: None)
    return requester, database, approvals, peer


def _send(requester: WorkRequester, database: FakeDatabase, peer: Peer) -> None:
    requester._send(
        object(),
        database.rows["search"],
        copy.deepcopy(database.rows["attempt"]),
        cast(WorkPeer, peer),
    )


# -- N1: dispatch claim ----------------------------------------------------------------


def test_dispatch_claim_is_published_before_the_https_send(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    search, attempt = _rows()
    child = FakeChild()
    requester, database, approvals, peer = _requester(monkeypatch, search, attempt, child=child)
    _send(requester, database, peer)
    assert [event for event, _ in child.events] == ["prepare", "save", "publish", "dispatch"]
    (state,) = child.states("dispatch_claimed")
    assert isinstance(state, AttemptState)
    record = database.rows["attempt"]["record"]
    assert (state.claimId, state.dispatchedAt) == (record["claimId"], record["dispatchedAt"])
    assert state.state == "uncertain" and state.attemptCharged
    assert state.search.attemptsUsed == database.rows["search"]["record"]["attemptsUsed"] == 1
    (plan, _), *_ = child.relays.values()
    assert plan.scopes == ["child"] and approvals.consumed == []


def test_approved_claim_stays_in_the_child_scope_and_consumes_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ticket 45 alone records approval use; the child N1 capsule never repeats it."""
    search, attempt = _rows(approval=True)
    child = FakeChild()
    requester, database, approvals, peer = _requester(monkeypatch, search, attempt, child=child)
    _send(requester, database, peer)
    (plan, state), *_ = child.relays.values()
    assert plan.scopes == ["child"] and plan.approvalId is None
    assert isinstance(state, AttemptState) and state.claimId is not None
    assert state.approvalId == attempt["record"]["approvalId"]
    assert approvals.consumed == [(UUID(attempt["record"]["approvalId"]), UUID(state.claimId))]


def test_action_and_child_capsules_describe_the_same_spent_claim(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With ticket 45's action capture active, N1 adopts its claim ID and clock."""
    search, attempt = _rows(approval=True)
    child = FakeChild()
    actions = FakeActions(active=True)
    requester, database, approvals, peer = _requester(
        monkeypatch, search, attempt, child=child, actions=actions
    )
    _send(requester, database, peer)
    ((action_plan, after, observed),) = actions.recorded
    (plan, state), *_ = child.relays.values()
    record = database.rows["attempt"]["record"]
    assert isinstance(state, AttemptState)
    assert state.claimId == action_plan.claimId == record["claimId"]
    assert state.dispatchedAt == action_plan.occurredAt == record["dispatchedAt"]
    assert database.rows["attempt"]["recovery_action_change_id"] == UUID(action_plan.changeId)
    assert after == requester._claim_digest(record)
    # One approval consumption, owned by the action capsule; none in the child plan.
    assert plan.scopes == ["child"] and plan.approvalId is None
    assert action_plan.approval is not None and observed == action_plan.approval
    assert approvals.consumed == [(UUID(record["approvalId"]), UUID(record["claimId"]))]
    assert [event for event, _ in child.events] == ["prepare", "save", "publish", "dispatch"]


def test_child_claim_that_disagrees_with_the_action_claim_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A child intent from a legacy claim never pairs with a different action claim."""
    search, attempt = _rows(approval=True)
    child = FakeChild()
    requester, database, approvals, peer = _requester(monkeypatch, search, attempt, child=child)
    original_save = requester._save
    calls = {"count": 0}

    def interrupted(connection: Any, row: dict[str, Any], *, attempt: bool = False) -> None:
        calls["count"] += 1
        if calls["count"] == 1:
            raise ServiceFault("storage_unavailable")
        original_save(connection, row, attempt=attempt)

    requester._save = interrupted  # type: ignore[method-assign]
    with pytest.raises(ServiceFault, match="storage_unavailable"):
        _send(requester, database, peer)
    actions = FakeActions(active=True)
    requester.store.actions = actions  # type: ignore[assignment]
    with pytest.raises(ServiceFault, match="conflict"):
        _send(requester, database, peer)
    assert "claimId" not in database.rows["attempt"]["record"]
    assert actions.recorded == [] and FakeBroker.instances[-1].dispatched == []


def test_exact_retry_reuses_the_original_claim_and_dispatch_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    search, attempt = _rows(approval=True)
    child = FakeChild()
    requester, database, approvals, peer = _requester(monkeypatch, search, attempt, child=child)
    original_save = requester._save
    calls = {"count": 0}

    def interrupted(connection: Any, row: dict[str, Any], *, attempt: bool = False) -> None:
        calls["count"] += 1
        if calls["count"] == 1:
            raise ServiceFault("storage_unavailable")
        original_save(connection, row, attempt=attempt)

    requester._save = interrupted  # type: ignore[method-assign]
    with pytest.raises(ServiceFault, match="storage_unavailable"):
        _send(requester, database, peer)
    assert "claimId" not in database.rows["attempt"]["record"] and child.relays == {}
    (first,) = child.intents.values()
    _send(requester, database, peer)
    (second,) = child.intents.values()
    assert first == second
    assert isinstance(first.proposal, AttemptState)
    record = database.rows["attempt"]["record"]
    assert record["claimId"] == first.proposal.claimId
    assert record["dispatchedAt"] == first.proposal.dispatchedAt
    # The approval is consumed by the same original claim on both attempts.
    assert {claim for _, claim in approvals.consumed} == {UUID(first.proposal.claimId or "")}
    assert len(FakeBroker.instances[-1].dispatched) == 1


def test_custody_outage_denies_the_claim_and_the_send(monkeypatch: pytest.MonkeyPatch) -> None:
    search, attempt = _rows(approval=True)
    child = FakeChild()
    child.unavailable = True
    requester, database, approvals, peer = _requester(monkeypatch, search, attempt, child=child)
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        _send(requester, database, peer)
    assert "claimId" not in database.rows["attempt"]["record"]
    assert approvals.consumed == [] and FakeBroker.instances[-1].dispatched == []


def test_unpublished_claim_blocks_the_send_until_publication_resumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    search, attempt = _rows()
    child = FakeChild()
    child.publish_down = True
    requester, database, _, peer = _requester(monkeypatch, search, attempt, child=child)
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        _send(requester, database, peer)
    # The claim committed and is spent, but the provider never received the request.
    assert database.rows["attempt"]["record"]["state"] == "uncertain"
    assert FakeBroker.instances[-1].dispatched == []
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        child.require_child_history(None, [("work_attempts", attempt["action_id"])])


def test_inactive_capture_keeps_the_legacy_claim(monkeypatch: pytest.MonkeyPatch) -> None:
    search, attempt = _rows(approval=True)
    child = FakeChild(active=False)
    requester, database, approvals, peer = _requester(monkeypatch, search, attempt, child=child)
    _send(requester, database, peer)
    record = database.rows["attempt"]["record"]
    assert set(record) - set(attempt["record"]) == {"claimId", "dispatchedAt", "attemptCharged"}
    assert record["state"] == "uncertain" and child.intents == {} and child.relays == {}
    assert approvals.consumed == [(UUID(record["approvalId"]), UUID(record["claimId"]))]
    assert FakeBroker.instances[-1].dispatched == [attempt["action_id"]]


# -- N2: provider decision -----------------------------------------------------------


def _decision(kind: str, revision: int, **extra: Any) -> dict[str, Any]:
    return {"decision": kind, "revision": revision, **extra}


def test_timeout_stays_uncertain_and_never_refunds(monkeypatch: pytest.MonkeyPatch) -> None:
    search, attempt = _rows(state="uncertain", used=1)
    child = FakeChild()
    requester, database, _, _ = _requester(
        monkeypatch,
        search,
        attempt,
        child=child,
        replies=[ServiceFault("peer_unavailable"), ServiceFault("peer_unavailable")],
    )
    view = requester.advance(object())
    assert view["state"] == "uncertain" and view["attemptsUsed"] == 1
    (state,) = child.states("decision_observed")
    assert isinstance(state, AttemptState)
    assert state.decision is None and not state.decisionAuthenticated
    assert state.search.attemptsUsed == 1 and state.state == "uncertain"
    assert child.events[-1] == ("publish", "decision_observed")
    # An unchanged second timeout records nothing new.
    requester.advance(object())
    assert len(child.states("decision_observed")) == 1


def test_authenticated_decline_refunds_the_spent_attempt(monkeypatch: pytest.MonkeyPatch) -> None:
    search, attempt = _rows(state="uncertain", used=1, old=True)
    child = FakeChild()
    reply = _decision(
        "declined", 4, decidedAt=_clock(0), decline={"code": "busy", "message": PRIVATE}
    )
    requester, database, _, _ = _requester(
        monkeypatch, search, attempt, child=child, replies=[reply]
    )
    view = requester.advance(object())
    assert view["attemptsUsed"] == 0 and view["state"] == "seeking"
    (state,) = child.states("decision_observed")
    assert isinstance(state, AttemptState)
    assert (state.state, state.decision, state.decisionRevision) == ("declined", "declined", 4)
    assert state.decisionAuthenticated and state.search.attemptsUsed == 0
    assert state.attemptCharged and state.claimId == attempt["record"]["claimId"]
    assert PRIVATE not in str([plan.model_dump() for plan, _ in child.relays.values()])
    assert PRIVATE not in str(database.rows["attempt"]["record"])
    assert child.events[-1] == ("publish", "decision_observed")


def test_older_reply_cannot_overwrite_a_newer_decision(monkeypatch: pytest.MonkeyPatch) -> None:
    search, attempt = _rows(state="uncertain", used=1)
    child = FakeChild()
    requester, database, _, _ = _requester(
        monkeypatch,
        search,
        attempt,
        child=child,
        replies=[_decision("pending", 5), _decision("expired", 3, decidedAt=_clock(0))],
    )
    requester.advance(object())
    assert database.rows["attempt"]["record"]["decisionRevision"] == 5
    view = requester.advance(object())
    assert view["state"] == "uncertain" and view["attemptsUsed"] == 1
    assert len(child.states("decision_observed")) == 1


def test_accepted_decision_records_the_task_before_the_view(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    search, attempt = _rows(state="uncertain", used=1)
    task = {"agentId": str(attempt["provider_id"]), "taskId": str(uuid4())}
    reply = _decision(
        "accepted",
        2,
        decidedAt=_clock(0),
        taskRef=task,
        acceptedTerms=attempt["record"]["terms"],
    )
    child = FakeChild()
    requester, _, _, _ = _requester(monkeypatch, search, attempt, child=child, replies=[reply])
    view = requester.advance(object())
    assert view["state"] == "accepted" and view["taskRef"] == task
    (state,) = child.states("decision_observed")
    assert isinstance(state, AttemptState) and state.taskId == task["taskId"]
    assert child.events[-1] == ("publish", "decision_observed")


def test_decision_is_denied_while_custody_is_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    search, attempt = _rows(state="uncertain", used=1)
    child = FakeChild()
    child.unavailable = True
    requester, database, _, _ = _requester(
        monkeypatch,
        search,
        attempt,
        child=child,
        replies=[_decision("expired", 2, decidedAt=_clock(0))],
    )
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        requester.advance(object())
    assert database.rows["search"]["record"]["attemptsUsed"] == 1
    assert database.rows["attempt"]["record"]["state"] == "uncertain"


def test_pending_decision_publication_blocks_the_next_view(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    search, attempt = _rows(state="uncertain", used=1)
    child = FakeChild()
    child.publish_down = True
    requester, _, _, _ = _requester(
        monkeypatch,
        search,
        attempt,
        child=child,
        replies=[_decision("pending", 1), ServiceFault("peer_unavailable")],
    )
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        requester.advance(object())
    # Resume republishes the committed relay before the history guard admits a view.
    child.publish_down = False
    assert requester.advance(object())["state"] == "uncertain"
    assert child.published == set(child.relays)


def test_inactive_capture_keeps_the_legacy_decision_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    search, attempt = _rows(state="uncertain", used=1)
    child = FakeChild(active=False)
    requester, database, _, _ = _requester(
        monkeypatch,
        search,
        attempt,
        child=child,
        replies=[_decision("withdrawn", 2, decidedAt=_clock(0))],
    )
    requester.advance(object())
    record = database.rows["attempt"]["record"]
    assert record["state"] == "declined" and "attemptCharged" not in record
    assert not {"decision", "decisionRevision", "decisionAuthenticated"} & set(record)
    assert child.intents == {}


# -- R1/R2/R3: attempt identities ----------------------------------------------------


def _owner(child: FakeChild) -> WorkRequester:
    requester = object.__new__(WorkRequester)
    requester.store = SimpleNamespace(child=child)  # type: ignore[assignment]
    return requester


def test_first_attempt_key_is_stable_for_an_exact_retry() -> None:
    search, attempt = _rows()
    attempt["record"] = {
        key: value for key, value in attempt["record"].items() if key not in {"terms"}
    }
    attempt["record"]["state"] = "preparing"
    del attempt["message"]["payload"]["requestUnitRef"]
    child = FakeChild()
    owner = _owner(child)
    state = owner._attempt_state(search, attempt)
    first, _ = owner._child_change(
        NO_CONNECTION, "attempt_started", attempt["action_id"], None, state
    )
    again, _ = owner._child_change(
        NO_CONNECTION, "attempt_started", attempt["action_id"], None, state
    )
    assert first is not None and again is not None and first.key == again.key
    assert len(child.intents) == 1
    child.unavailable = True
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        owner._child_change(NO_CONNECTION, "attempt_started", attempt["action_id"], None, state)
    assert _owner(FakeChild(active=False))._child_change(
        NO_CONNECTION, "attempt_started", attempt["action_id"], None, state
    ) == (None, state)


def test_prepared_attempt_reuses_the_originally_proposed_approval() -> None:
    search, attempt = _rows()
    preparing = copy.deepcopy(attempt)
    preparing["record"]["state"] = "preparing"
    del preparing["record"]["terms"]
    del preparing["message"]["payload"]["requestUnitRef"]
    child = FakeChild()
    owner = _owner(child)
    before = owner._attempt_state(search, preparing)
    first_record = dict(attempt["record"], approvalId=str(uuid4()))
    retry_record = dict(attempt["record"], approvalId=str(uuid4()))
    _, first = owner._child_change(
        NO_CONNECTION,
        "attempt_prepared",
        attempt["action_id"],
        before,
        owner._attempt_state(search, dict(attempt, record=first_record)),
        fresh={"approvalId"},
    )
    _, retried = owner._child_change(
        NO_CONNECTION,
        "attempt_prepared",
        attempt["action_id"],
        before,
        owner._attempt_state(search, dict(attempt, record=retry_record)),
        fresh={"approvalId"},
    )
    assert isinstance(retried, AttemptState) and isinstance(first, AttemptState)
    assert retried.approvalId == first.approvalId == first_record["approvalId"]
    # A different allocation is not an exact retry of the same preparation.
    moved = copy.deepcopy(attempt)
    moved["message"]["payload"]["requestUnitRef"]["allocationId"] = str(uuid4())
    prepared, _ = owner._child_change(
        NO_CONNECTION,
        "attempt_prepared",
        attempt["action_id"],
        before,
        owner._attempt_state(search, moved),
        fresh={"approvalId"},
    )
    assert prepared is not None and len(child.intents) == 2


def _retry_rows(search: dict[str, Any], attempt: dict[str, Any], started: str) -> dict[str, Any]:
    retried = copy.deepcopy(search)
    retried["record"].update(
        state="seeking",
        retryOf=str(attempt["request_id"]),
        retryStartedAt=started,
        retryContract=attempt["message"]["payload"]["capabilityRef"],
    )
    return retried


def test_retry_authorization_keeps_the_original_retry_clock_and_count() -> None:
    search, attempt = _rows(state="uncertain", used=1)
    search["record"]["state"] = "uncertain"
    child = FakeChild()
    owner = _owner(child)
    before = owner._attempt_state(search, attempt)
    _, first = owner._child_change(
        NO_CONNECTION,
        "attempt_retry_authorized",
        attempt["action_id"],
        before,
        owner._attempt_state(_retry_rows(search, attempt, _clock(0)), attempt),
        fresh={"search": {"retryStartedAt"}},
    )
    _, again = owner._child_change(
        NO_CONNECTION,
        "attempt_retry_authorized",
        attempt["action_id"],
        before,
        owner._attempt_state(_retry_rows(search, attempt, _clock(30)), attempt),
        fresh={"search": {"retryStartedAt"}},
    )
    assert isinstance(first, AttemptState) and isinstance(again, AttemptState)
    assert again.search.retryStartedAt == first.search.retryStartedAt
    assert again.search.attemptsUsed == before.search.attemptsUsed == 1
    # The authorization must name the attempt it replaces.
    wrong = _retry_rows(search, attempt, _clock(0))
    wrong["record"]["retryOf"] = str(uuid4())
    with pytest.raises(ValueError, match="child_attempt_retry"):
        ChildChangePlan(
            operation="attempt_retry_authorized",
            changeId="00000000-0000-5000-8000-000000000001",
            subjectId=str(attempt["action_id"]),
            mandatory=False,
            before=before,
            proposal=owner._attempt_state(wrong, attempt),
        )


def test_interrupted_retry_with_a_reissued_check_keeps_the_original_retry_clock() -> None:
    # F9: a retry interrupted before SQL may be resumed with a re-issued
    # conditional check (new expiry). It must reuse the first intent instead of
    # minting a fresh retryStartedAt or orphaning that intent.
    search, attempt = _rows(state="uncertain", used=1)
    search["record"]["state"] = "uncertain"
    child = FakeChild()
    owner = _owner(child)
    before = owner._attempt_state(search, attempt)
    results = []
    for started, expires in ((_clock(0), _clock(600)), (_clock(30), _clock(900))):
        retried = _retry_rows(search, attempt, started)
        retried["record"]["retryCheck"] = {
            "checkRef": {"definitionId": str(uuid4())},
            "expiresAt": expires,
        }
        results.append(
            owner._child_change(
                NO_CONNECTION,
                "attempt_retry_authorized",
                attempt["action_id"],
                before,
                owner._attempt_state(retried, attempt),
                fresh=RETRY_FRESH_FIELDS,
            )
        )
    (first_prepared, first), (again_prepared, again) = results
    assert first_prepared is not None and again_prepared is not None
    assert again_prepared.key == first_prepared.key and len(child.intents) == 1
    assert isinstance(first, AttemptState) and isinstance(again, AttemptState)
    assert again.search.retryStartedAt == first.search.retryStartedAt
    assert again.search.retryCheckExpiresAt == first.search.retryCheckExpiresAt


def test_a_later_retry_may_replace_an_earlier_one_but_never_rewinds() -> None:
    search, attempt = _rows(state="uncertain", used=2)
    search["record"].update(
        state="uncertain",
        retryOf=str(uuid4()),
        retryStartedAt=_clock(-5),
        retryContract=attempt["message"]["payload"]["capabilityRef"],
    )
    owner = _owner(FakeChild())
    before = owner._attempt_state(search, attempt)
    owner._child_change(
        NO_CONNECTION,
        "attempt_retry_authorized",
        attempt["action_id"],
        before,
        owner._attempt_state(_retry_rows(search, attempt, _clock(0)), attempt),
        fresh={"search": {"retryStartedAt"}},
    )
    with pytest.raises(ValueError, match="child_attempt_retry"):
        owner._child_change(
            NO_CONNECTION,
            "attempt_retry_authorized",
            attempt["action_id"],
            before,
            owner._attempt_state(_retry_rows(search, attempt, _clock(-60)), attempt),
            fresh={"search": {"retryStartedAt"}},
        )


def test_projection_refuses_rows_without_closed_facts() -> None:
    search, attempt = _rows()
    del search["record"]["acceptBy"]
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        WorkRequester._attempt_state(search, attempt)


# -- R4 and S5: parent binding and history ------------------------------------------


class ScriptedConnection:
    """Answer the fixed owner queries with scripted values."""

    def __init__(self, answers: dict[str, Any]) -> None:
        self.answers = answers
        self.statements: list[str] = []

    def execute(self, statement: Any, parameters: Any = None) -> Any:
        sql = str(statement)
        self.statements.append(sql)
        for fragment, value in self.answers.items():
            if fragment in sql:
                return SimpleNamespace(
                    scalar_one_or_none=lambda value=value: value,
                    scalars=lambda value=value: SimpleNamespace(all=lambda: list(value)),
                )
        raise AssertionError(sql)


def _parent(complete_by: str) -> dict[str, Any]:
    return {
        "task_id": uuid4(),
        "record": {
            "revision": 7,
            "acceptedTerms": {"completeBy": complete_by},
            "cancellation": {"state": "none", "childrenStopState": "none"},
        },
    }


def test_child_binding_pins_parent_acceptance_limits_and_deadline() -> None:
    owner = _owner(FakeChild())
    parent = _parent(_clock(600))
    connection = ScriptedConnection(
        {
            "recovery_work_acceptances": UUID("6b7f3c7e-1d2a-5f00-8a00-000000000001"),
            "task_limits": {"completionSeconds": 300},
        }
    )
    before = owner._binding_state(connection, parent)  # type: ignore[arg-type]
    parent["record"]["revision"] += 1
    parent["record"]["cancellation"]["childrenStopState"] = "unconfirmed"
    action, request = uuid4(), uuid4()
    after = owner._binding_state(
        connection,  # type: ignore[arg-type]
        parent,
        (action, request, datetime.fromisoformat(_clock(300))),
    )
    prepared, bound = owner._child_change(
        NO_CONNECTION, "child_bound", parent["task_id"], before, after
    )
    assert prepared is not None and prepared.plan.family == "work_tasks"
    assert bound.model_dump()["childActionId"] == str(action)
    # A child can never extend the parent deadline.
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        owner._binding_state(
            connection,  # type: ignore[arg-type]
            parent,
            (action, request, datetime.fromisoformat(_clock(900))),
        )
    # Nor bind without the retained parent acceptance.
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        owner._binding_state(
            ScriptedConnection({"recovery_work_acceptances": None}),  # type: ignore[arg-type]
            parent,
        )


def _scope(parent: UUID | None) -> WorkSearchScope:
    now = datetime.now(UTC)
    return WorkSearchScope(
        scope_id=uuid4(),
        identity=None,  # type: ignore[arg-type]
        goal_id=uuid4(),
        operation_id=uuid4(),
        artifact_ids=frozenset(),
        started_at=now,
        accept_by=now,
        input_due_by=now,
        complete_by=now,
        parent_task_id=parent,
    )


def test_history_guard_names_every_attempt_and_the_parent() -> None:
    child = FakeChild()
    owner = _owner(child)
    actions = [uuid4(), uuid4()]
    parent = uuid4()
    connection = ScriptedConnection({"control.work_attempts": actions})
    owner._child_history(connection, _scope(parent))  # type: ignore[arg-type]
    assert child.history[-1] == [
        ("work_attempts", actions[0]),
        ("work_attempts", actions[1]),
        ("work_tasks", parent),
    ]
    # The subject query is bounded one past the limit so overflow denies.
    assert "LIMIT :limit" in connection.statements[-1]
    many = ScriptedConnection({"control.work_attempts": [uuid4()] * MAX_HISTORY_SUBJECTS})
    with pytest.raises(ServiceFault, match="journal_capacity_exceeded"):
        owner._child_history(many, _scope(parent))  # type: ignore[arg-type]
    idle = FakeChild(active=False)
    quiet = ScriptedConnection({})
    _owner(idle)._child_history(quiet, _scope(parent))  # type: ignore[arg-type]
    assert quiet.statements == [] and idle.history == []


def test_unpublished_parent_binding_denies_the_parent_read() -> None:
    child = FakeChild()
    parent = _parent(_clock(600))
    goal = uuid4()
    parent["record"]["acceptedTerms"]["rootGoalRef"] = {"goalId": str(goal)}
    owner = _owner(child)
    owner.parent_work = SimpleNamespace(  # type: ignore[assignment]
        cancellation=SimpleNamespace(load=lambda connection, task: parent),
        _advance_task=lambda connection, row: None,
    )
    scope = _scope(parent["task_id"])
    scope = WorkSearchScope(**{**scope.__dict__, "goal_id": goal})
    assert owner._parent(None, scope) is parent  # type: ignore[arg-type]
    plan = ChildChangePlan(
        operation="child_bound",
        changeId="00000000-0000-5000-8000-000000000002",
        subjectId=str(parent["task_id"]),
        mandatory=False,
        before=_binding(parent),
    )
    child.relays[plan.changeId] = (plan, _binding(parent))
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        owner._parent(None, scope)  # type: ignore[arg-type]
    child.published.add(plan.changeId)
    assert owner._parent(None, scope) is parent  # type: ignore[arg-type]


def _binding(parent: dict[str, Any]) -> Any:
    from mycelial.services.recovery_child_change_types import ParentBindingState

    return ParentBindingState(
        parentTaskId=str(parent["task_id"]),
        parentRevision=parent["record"]["revision"],
        parentAcceptanceTransactionId="6b7f3c7e-1d2a-5f00-8a00-000000000001",
        inheritedLimitsSha256="d" * 64,
        parentCompleteBy=parent["record"]["acceptedTerms"]["completeBy"],
        childrenStopState="none",
    )


def test_delegation_records_on_the_same_attempt_share_its_publication_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """N5/S1 delegation-kind relays share the attempt's family and subject."""
    from mycelial.services.recovery_child_change_types import DelegationState

    search, attempt = _rows()
    child = FakeChild()
    requester, database, _, peer = _requester(monkeypatch, search, attempt, child=child)
    delegation = DelegationState(
        parentTaskId=str(uuid4()),
        actionId=str(attempt["action_id"]),
        requestId=str(attempt["request_id"]),
        providerId=str(attempt["provider_id"]),
        claimed=False,
        stopKind="none",
    )
    plan = ChildChangePlan(
        operation="child_observed",
        changeId="00000000-0000-5000-8000-000000000003",
        subjectId=str(attempt["action_id"]),
        mandatory=False,
        before=delegation,
    )
    child.relays[plan.changeId] = (plan, delegation)
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        _send(requester, database, peer)
    assert FakeBroker.instances[-1].dispatched == []
    child.published.add(plan.changeId)
    _send(requester, database, peer)
    assert FakeBroker.instances[-1].dispatched == [attempt["action_id"]]


def test_requester_guard_uses_the_goal_work_publication_guard() -> None:
    """The requester calls the N4 owner guard directly, not a local copy."""
    from mycelial.services import goal_work

    imported = vars(requester_module)["require_goal_work_publication"]
    assert imported is goal_work.require_goal_work_publication


# -- N1: a claimed send survives a concurrently committed root relay ----------------


class _DeniedBroker(FakeBroker):
    """Deny the dispatch scope check while scripted relays are unpublished."""

    denials: list[ServiceFault] = []

    def dispatch(self, session: object, action: UUID) -> None:
        if _DeniedBroker.denials:
            raise _DeniedBroker.denials.pop(0)
        super().dispatch(session, action)


def _denied_send(
    monkeypatch: pytest.MonkeyPatch, denials: list[ServiceFault]
) -> tuple[WorkRequester, FakeDatabase, Peer, list[object]]:
    search, attempt = _rows()
    child = FakeChild()
    requester, database, _, peer = _requester(monkeypatch, search, attempt, child=child)
    _DeniedBroker.denials = denials
    monkeypatch.setattr(requester_module, "DisclosureBroker", _DeniedBroker)
    resumed: list[object] = []
    requester._resume_child = resumed.append  # type: ignore[method-assign, assignment]
    return requester, database, peer, resumed


def test_root_relay_committed_after_n1_is_resumed_and_the_claim_is_still_sent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Before this fix the claimed attempt stayed uncertain and was never sent."""
    requester, database, peer, resumed = _denied_send(
        monkeypatch, [ServiceFault("journal_capture_pending")]
    )
    _send(requester, database, peer)
    assert len(resumed) == 1
    (broker,) = FakeBroker.instances
    assert broker.dispatched == [database.rows["attempt"]["action_id"]]
    assert database.rows["attempt"]["record"]["state"] == "uncertain"


def test_a_persistent_gap_still_denies_the_claimed_send_after_bounded_resumes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    denials = [
        ServiceFault("journal_capture_pending")
        for _ in range(requester_module.DISPATCH_RESUMES + 1)
    ]
    requester, database, peer, resumed = _denied_send(monkeypatch, denials)
    with pytest.raises(ServiceFault, match="journal_capture_pending"):
        _send(requester, database, peer)
    assert len(resumed) == requester_module.DISPATCH_RESUMES
    assert FakeBroker.instances[-1].dispatched == []


def test_other_dispatch_refusals_are_not_retried(monkeypatch: pytest.MonkeyPatch) -> None:
    requester, database, peer, resumed = _denied_send(
        monkeypatch, [ServiceFault("journal_unavailable")]
    )
    with pytest.raises(ServiceFault, match="journal_unavailable"):
        _send(requester, database, peer)
    assert resumed == [] and FakeBroker.instances[-1].dispatched == []
