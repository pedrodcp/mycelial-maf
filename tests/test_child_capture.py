"""Keep child-task capture closed, bounded, owner-pinned and fail-closed (ticket 46)."""

from __future__ import annotations

import base64
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from pydantic import ValidationError
from sqlalchemy import Connection

from mycelial.services import recovery_accounting_changes
from mycelial.services.recovery_accounting_changes import AccountingCapture
from mycelial.services.recovery_child_change_types import (
    CHILD_OPERATIONS,
    MAX_PLAN_BYTES,
    AttemptSearchFacts,
    AttemptState,
    ChildChangePlan,
    DelegationState,
    GoalWorkState,
    ParentBindingState,
    ProviderDecisionState,
    TaskCancellationState,
    mandatory_rule,
    provider_decision_subject,
)
from mycelial.services.recovery_child_changes import (
    ChildCapture,
    PreparedChild,
    bind_child_quota,
)
from mycelial.services.recovery_journal import (
    RECEIPT_DOMAIN,
    RECORD_DOMAIN,
    AppendReceipt,
    AuthorityRef,
    ChildChangeCapsule,
    ChildChangeIntent,
    EntityRef,
    JournalRecord,
    SignedRecord,
    TransactionState,
    authority_completion_hash,
    child_change_binding,
    child_change_entities,
    child_change_transaction_id,
    digest,
    sign,
    unsigned,
)
from mycelial.services.recovery_quota_accounting import (
    QUOTA_CAPTURE,
    QuotaCaptureTransaction,
    QuotaOwner,
    bind_quota_owner,
)
from mycelial.services.settings import ServiceFault

NOW = "2026-11-21T12:00:00Z"
LATER = "2026-11-21T13:00:00Z"
LATEST = "2026-11-21T14:00:00Z"
END = "2026-11-21T15:00:00Z"


def _id() -> str:
    return str(uuid4())


def _search(**changes: Any) -> AttemptSearchFacts:
    values: dict[str, Any] = {
        "state": "pending",
        "candidateCount": 1,
        "requestCount": 1,
        "attemptsUsed": 0,
        "startedAt": NOW,
        "acceptBy": LATER,
        "inputDueBy": LATEST,
        "completeBy": END,
    }
    return AttemptSearchFacts.model_validate(values | changes)


def _attempt(**changes: Any) -> AttemptState:
    values: dict[str, Any] = {
        "actionId": _id(),
        "requestId": _id(),
        "providerId": _id(),
        "goalId": _id(),
        "operationId": _id(),
        "scopeId": _id(),
        "rootGoalAgentId": _id(),
        "rootGoalId": _id(),
        "state": "preparing",
        "messageSha256": "a" * 64,
        "policyActivationId": _id(),
        "policyRevision": 1,
        "search": _search(),
    }
    return AttemptState.model_validate(values | changes)


def _prepared(attempt: AttemptState, **changes: Any) -> AttemptState:
    return attempt.model_copy(
        update={"state": "prepared", "allocationId": _id(), "termsSha256": "b" * 64} | changes
    )


def _claimed(prepared: AttemptState) -> AttemptState:
    return prepared.model_copy(
        update={
            "state": "uncertain",
            "claimId": _id(),
            "dispatchedAt": LATER,
            "attemptCharged": True,
            "search": prepared.search.model_copy(
                update={"attemptsUsed": prepared.search.attemptsUsed + 1}
            ),
        }
    )


def _plan(operation: Any, before: Any, **changes: Any) -> ChildChangePlan:
    rule = mandatory_rule(operation)
    subject = (
        changes.pop("subjectId")
        if "subjectId" in changes
        else (
            before.actionId
            if isinstance(before, (AttemptState, GoalWorkState, DelegationState))
            else before.parentTaskId
            if isinstance(before, ParentBindingState)
            else str(provider_decision_subject(before.requesterId, before.requestId))
            if isinstance(before, ProviderDecisionState)
            else before.taskId
        )
    )
    values: dict[str, Any] = {
        "operation": operation,
        "changeId": str(uuid5(NAMESPACE_URL, _id())),
        "subjectId": subject,
        "mandatory": rule == "always",
        "before": before,
    }
    return ChildChangePlan.model_validate(values | changes)


def test_every_operation_maps_to_one_child_family_and_mandatory_rule() -> None:
    assert set(CHILD_OPERATIONS) == {
        "attempt_started",
        "attempt_retry_authorized",
        "attempt_prepared",
        "child_bound",
        "dispatch_claimed",
        "decision_observed",
        "provider_decision_closed",
        "request_withdrawn",
        "goal_work_changed",
        "child_stop_intent",
        "child_observed",
        "task_cancel_requested",
        "task_cancel_settled",
        "root_child_observed",
    }
    assert {family for family, *_ in CHILD_OPERATIONS.values()} == {
        "work_attempts",
        "work_tasks",
        "goal_work",
    }
    always = {name for name in CHILD_OPERATIONS if mandatory_rule(name) == "always"}
    assert always == {
        "provider_decision_closed",
        "request_withdrawn",
        "child_stop_intent",
        "task_cancel_requested",
    }
    conditional = {name for name in CHILD_OPERATIONS if mandatory_rule(name) == "conditional"}
    assert conditional == {"goal_work_changed", "child_observed"}


def test_plan_rejects_free_text_unknown_operations_coercion_and_local_clocks() -> None:
    attempt = _attempt()
    _plan("attempt_prepared", attempt)
    valid = _plan("attempt_prepared", attempt).model_dump()
    for invalid in (
        {"explanation": "provider said no because of private reasons"},
        {"operation": "attempt_deleted"},
        {"mandatory": "yes"},
    ):
        with pytest.raises(ValidationError):
            ChildChangePlan.model_validate(valid | invalid)
    raw = attempt.model_dump()
    for field_name, value in (
        ("message", {"payload": {"secret": "x"}}),
        ("contract", {"retrySafety": {"mode": "repeat_safe"}}),
        ("messageSha256", "not-a-digest"),
        ("policyRevision", "1"),
    ):
        with pytest.raises(ValidationError):
            AttemptState.model_validate(raw | {field_name: value})
    with pytest.raises(ValidationError):
        _search(acceptBy="2026-11-21T13:00:00+01:00")
    with pytest.raises(ValidationError):
        ProviderDecisionState.model_validate(
            {
                "requesterId": _id(),
                "requestId": _id(),
                "messageSha256": "c" * 64,
                "decision": "declined",
                "declineCode": "policy_denied",
                "decline": {"message": "free text never enters custody"},
                "revision": 2,
                "decidedAt": NOW,
            }
        )


def test_plan_enforces_mandatory_flags_subjects_and_size_bound() -> None:
    attempt = _attempt()
    with pytest.raises(ValidationError, match="child_mandatory_flag"):
        _plan("attempt_prepared", attempt, mandatory=True)
    decision = ProviderDecisionState(
        requesterId=_id(), requestId=_id(), messageSha256="c" * 64, decision="pending", revision=1
    )
    with pytest.raises(ValidationError, match="child_mandatory_flag"):
        _plan("request_withdrawn", decision, mandatory=False)
    with pytest.raises(ValidationError, match="child_subject_mismatch"):
        _plan("attempt_prepared", attempt, subjectId=_id())
    with pytest.raises(ValidationError, match="child_before_required"):
        _plan("attempt_prepared", None, subjectId=attempt.actionId)
    with pytest.raises(ValidationError, match="child_before_required"):
        _plan("attempt_started", attempt)
    with pytest.raises(ValidationError, match="child_before_type"):
        _plan("child_bound", attempt, subjectId=attempt.actionId)
    assert len(_plan("attempt_prepared", attempt).model_dump_json()) < MAX_PLAN_BYTES


def test_attempt_transitions_keep_original_identities_clocks_and_counts() -> None:
    attempt = _attempt()
    start = _plan("attempt_started", None, subjectId=attempt.actionId)
    start.validate_completion(attempt)
    prepared = _prepared(attempt)
    plan = _plan("attempt_prepared", attempt)
    plan.validate_completion(prepared)
    for regressed in (
        prepared.model_copy(update={"providerId": _id()}),
        prepared.model_copy(update={"search": _search(completeBy="2026-11-21T16:00:00Z")}),
        prepared.model_copy(update={"search": _search(attemptsUsed=1)}),
    ):
        with pytest.raises(ValueError):
            plan.validate_completion(regressed)
    claim = _plan("dispatch_claimed", prepared)
    claim.validate_completion(_claimed(prepared))
    with pytest.raises(ValueError, match="child_attempt_dispatch"):
        claim.validate_completion(_claimed(prepared).model_copy(update={"search": prepared.search}))


def test_decline_refund_requires_an_authenticated_provider_decision() -> None:
    claimed = _claimed(_prepared(_attempt()))
    plan = _plan("decision_observed", claimed)
    refunded = claimed.model_copy(
        update={
            "state": "declined",
            "decision": "declined",
            "decisionRevision": 2,
            "decisionAuthenticated": True,
            "search": claimed.search.model_copy(update={"attemptsUsed": 0}),
        }
    )
    plan.validate_completion(refunded)
    with pytest.raises(ValueError):
        plan.validate_completion(refunded.model_copy(update={"decisionAuthenticated": False}))
    timeout = claimed.model_copy(
        update={
            "decision": "uncertain",
            "search": claimed.search.model_copy(update={"attemptsUsed": 0}),
        }
    )
    with pytest.raises(ValueError, match="child_attempt_refund"):
        plan.validate_completion(timeout)


def test_child_binding_never_extends_the_parent_deadline_or_limits() -> None:
    parent = ParentBindingState(
        parentTaskId=_id(),
        parentRevision=3,
        parentAcceptanceTransactionId=_id(),
        inheritedLimitsSha256="d" * 64,
        parentCompleteBy=LATEST,
        childrenStopState="none",
    )
    bound = parent.model_copy(
        update={
            "parentRevision": 4,
            "childActionId": _id(),
            "childRequestId": _id(),
            "childCompleteBy": LATER,
        }
    )
    plan = _plan("child_bound", parent)
    plan.validate_completion(ParentBindingState.model_validate(bound.model_dump()))
    with pytest.raises(ValidationError, match="child_binding_deadline_extended"):
        ParentBindingState.model_validate(bound.model_dump() | {"childCompleteBy": END})
    with pytest.raises(ValueError, match="child_binding_change"):
        plan.validate_completion(bound.model_copy(update={"inheritedLimitsSha256": "e" * 64}))


def test_conditional_mandatory_results_must_be_restrictions() -> None:
    delegation = DelegationState(
        parentTaskId=_id(),
        actionId=_id(),
        requestId=_id(),
        providerId=_id(),
        claimed=False,
        stopKind="none",
    )
    plan = _plan("child_observed", delegation, mandatory=True)
    plan.validate_completion(delegation.model_copy(update={"childState": "never_accepted"}))
    with pytest.raises(ValueError, match="child_mandatory_without_restriction"):
        plan.validate_completion(delegation.model_copy(update={"childState": "uncertain"}))
    stop = _plan("child_stop_intent", delegation.model_copy(update={"claimed": True}))
    with pytest.raises(ValueError, match="child_delegation_claimed"):
        stop.validate_completion(
            delegation.model_copy(update={"claimed": True, "childState": "never_accepted"})
        )


def test_cancellation_intent_keeps_reason_and_original_clock() -> None:
    task = TaskCancellationState(
        taskId=_id(),
        requesterId=_id(),
        requestId=_id(),
        revision=1,
        lifecycle="open",
        cancellationState="none",
        cancellationUpdatedAt=NOW,
        childrenStopState="unconfirmed",
        updatedAt=NOW,
    )
    requested = task.model_copy(
        update={
            "revision": 2,
            "cancellationState": "requested",
            "reason": "deadline_elapsed",
            "cancellationUpdatedAt": LATER,
            "updatedAt": LATER,
        }
    )
    _plan("task_cancel_requested", task).validate_completion(requested)
    settle = _plan("task_cancel_settled", requested)
    settle.validate_completion(
        requested.model_copy(update={"revision": 3, "cancellationState": "unconfirmed"})
    )
    with pytest.raises(ValueError, match="child_cancellation_settlement"):
        settle.validate_completion(
            requested.model_copy(update={"cancellationState": "unconfirmed", "reason": None})
        )


AUTHORITY = AuthorityRef(kind="agent", id=str(uuid4()))
STREAM, SERVICE, PRODUCER_KEY = str(uuid4()), str(uuid4()), "producer-1"


def _intent(plan: ChildChangePlan) -> ChildChangeIntent:
    return ChildChangeIntent(
        transactionId=child_change_transaction_id(
            AUTHORITY, STREAM, 1, SERVICE, PRODUCER_KEY, plan.changeId
        ),
        bindingSha256=child_change_binding(plan),
        scopes=plan.scopes,
        entities=child_change_entities(plan),
        plan=plan,
    )


@dataclass
class _Chain:
    key: Ed25519PrivateKey = field(default_factory=Ed25519PrivateKey.generate)
    records: list[tuple[SignedRecord, AppendReceipt]] = field(default_factory=list)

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
            transactionId=data.transactionId if phase == "intent" else self._last_transaction(),
            producerServiceId=SERVICE,
            producerKeyId=PRODUCER_KEY,
            phase=cast(Any, phase),
            scopes=cast(Any, data.plan.scopes),
            entities=child_change_entities(data.plan),
            bindingSha256=child_change_binding(data.plan),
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

    def _last_transaction(self) -> str:
        return cast(str, self.records[-1][0].record.transactionId)


def _pair(operation: Any = "attempt_prepared") -> tuple[_Chain, ChildChangePlan, AttemptState]:
    attempt = _attempt()
    plan = _plan(operation, attempt)
    return _Chain(), plan, _prepared(attempt)


def test_journal_records_pin_child_owner_transaction_scope_and_entities() -> None:
    chain, plan, after = _pair()
    intent = chain.append(_intent(plan), phase="intent")
    capsule = ChildChangeCapsule(intentHash=intent.recordHash, plan=plan, after=after)
    chain.append(capsule, phase="commit")
    assert authority_completion_hash(capsule) is not None
    # A different producer epoch or a network authority cannot own a child record.
    network = AuthorityRef(kind="network", id=AUTHORITY.id)
    with pytest.raises(ValidationError, match="journal_invalid_child_transaction"):
        _Chain().append(_intent(plan), phase="intent", authority=network)
    foreign = ChildChangeIntent.model_validate(
        _intent(plan).model_dump() | {"transactionId": str(uuid4())}
    )
    with pytest.raises(ValidationError, match="journal_invalid_child_transaction"):
        _Chain().append(foreign, phase="intent")
    with pytest.raises(ValidationError, match="journal_invalid_child_intent"):
        ChildChangeIntent.model_validate(_intent(plan).model_dump() | {"scopes": ["action"]})
    with pytest.raises(ValidationError, match="journal_invalid_child_intent"):
        ChildChangeIntent.model_validate(
            _intent(plan).model_dump()
            | {"entities": [EntityRef(family="work_tasks", id=plan.subjectId).model_dump()]}
        )


def test_approved_claim_stays_in_the_child_scope_and_never_consumes_the_approval() -> None:
    """Ticket 45's action capsule is the only record of an approval consumption."""
    approval = _id()
    prepared = _prepared(_attempt(), approvalId=approval)
    plan = _plan("dispatch_claimed", prepared)
    assert plan.scopes == ["child"]
    assert [entity.family for entity in child_change_entities(plan)] == ["work_attempts"]
    chain = _Chain()
    intent = chain.append(_intent(plan), phase="intent")
    chain.append(
        ChildChangeCapsule(intentHash=intent.recordHash, plan=plan, after=_claimed(prepared)),
        phase="commit",
    )
    for operation, before in (
        ("dispatch_claimed", prepared),
        ("attempt_prepared", _attempt(approvalId=approval)),
    ):
        with pytest.raises(ValidationError, match="child_approval_scope"):
            _plan(operation, before, approvalId=approval)


def test_binding_and_transaction_identity_are_deterministic() -> None:
    _, plan, _ = _pair()
    copy = ChildChangePlan.model_validate(plan.model_dump())
    assert child_change_binding(copy) == child_change_binding(plan)
    first = child_change_transaction_id(AUTHORITY, STREAM, 1, SERVICE, PRODUCER_KEY, plan.changeId)
    assert first == child_change_transaction_id(
        AUTHORITY, STREAM, 1, SERVICE, PRODUCER_KEY, plan.changeId
    )
    assert first != child_change_transaction_id(
        AUTHORITY, STREAM, 2, SERVICE, PRODUCER_KEY, plan.changeId
    )
    changed = _plan("attempt_prepared", plan.before, changeId=str(uuid4()))
    assert child_change_binding(changed) != child_change_binding(plan)
    state = TransactionState(
        state="pending",
        intentReceipt=AppendReceipt(
            authorityRef=AUTHORITY,
            streamId=STREAM,
            epoch=1,
            transactionId=first,
            phase="intent",
            sequence=1,
            recordHash="f" * 64,
            bindingSha256=child_change_binding(plan),
            keyId="record-1",
        ),
        terminalReceipt=None,
        childPlan=plan,
    )
    with pytest.raises(ValidationError, match="journal_invalid_child_intent"):
        TransactionState.model_validate(state.model_dump() | {"childPlan": changed.model_dump()})


def test_restore_pairs_child_intents_only_with_child_capsules() -> None:
    from mycelial.services.restore_journal import _terminal

    chain, plan, after = _pair()
    intent = chain.append(_intent(plan), phase="intent")
    terminal = chain.append(
        ChildChangeCapsule(intentHash=intent.recordHash, plan=plan, after=after), phase="commit"
    )
    _terminal(intent, terminal)
    other_chain, other_plan, other_after = _pair()
    other = other_chain.append(_intent(other_plan), phase="intent")
    with pytest.raises(ServiceFault, match="^restore_journal_unavailable$"):
        _terminal(other, terminal)


def test_custodian_replay_pairs_child_records_and_rejects_foreign_capsules() -> None:
    from mycelial.services.recovery_journal_custodian import (
        JournalCustodian,
        _Anchor,
        _Ledger,
    )
    from mycelial.services.recovery_journal_ledger import StoredEntry

    chain, plan, after = _pair()
    intent = chain.append(_intent(plan), phase="intent")
    chain.append(
        ChildChangeCapsule(intentHash=intent.recordHash, plan=plan, after=after), phase="commit"
    )
    custodian = object.__new__(JournalCustodian)

    def ledger() -> _Ledger:
        registration = SimpleNamespace(
            authorityRef=AUTHORITY,
            streamId=STREAM,
            activeEpoch=1,
            recordKeys=[SimpleNamespace(keyId="record-1", publicKey=chain.public)],
        )
        anchor = _Anchor(streamId=STREAM, epoch=1, headSequence=0, headHash="0" * 64)
        return _Ledger(cast(Any, registration), anchor)

    replay = ledger()
    for signed, receipt in chain.records:
        entry = StoredEntry(signed=signed, receipt=receipt)
        custodian._verify_entry(replay, entry)
        custodian._remember(replay, entry)
    assert replay.transactions[cast(str, intent.record.transactionId)].terminal is not None
    # Child custody never grants coverage; only the scopes it names are recorded.
    assert replay.scopes == {"child"}

    # A capsule whose plan differs from the reserved intent never pairs with it.
    foreign_chain, foreign_plan, _ = _pair()
    foreign_chain.key = chain.key
    first = foreign_chain.append(_intent(foreign_plan), phase="intent")
    broken = ledger()
    entry = StoredEntry(signed=first, receipt=foreign_chain.records[0][1])
    custodian._verify_entry(broken, entry)
    custodian._remember(broken, entry)
    forged = ChildChangeCapsule(
        intentHash=first.recordHash,
        plan=plan.model_copy(update={"changeId": foreign_plan.changeId}),
        after=after,
    )
    signed = foreign_chain.append(forged, phase="commit")
    with pytest.raises(ServiceFault, match="^journal_unavailable$"):
        custodian._verify_entry(
            broken, StoredEntry(signed=signed, receipt=foreign_chain.records[-1][1])
        )


@dataclass
class _Result:
    value: Any = 0

    def scalar_one(self) -> Any:
        return self.value


@dataclass
class _Connection:
    statements: list[tuple[str, dict[str, Any] | None]] = field(default_factory=list)

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Result:
        self.statements.append((str(statement), parameters))
        return _Result(0)


def _capture(profile: str | None, kind: str = "agent") -> ChildCapture:
    settings = SimpleNamespace(kind=kind, recovery_journal_profile=profile)
    return ChildCapture(cast(Any, SimpleNamespace(settings=settings)))


def test_capture_is_inactive_without_profile_or_for_network_services() -> None:
    connection = _Connection()
    assert _capture(None).active(cast(Connection, connection)) is False
    assert (
        _capture("/missing/profile.json", kind="network").active(cast(Connection, connection))
        is False
    )
    assert (
        _capture(None).prepare(
            cast(Connection, connection), "attempt_prepared", uuid4(), uuid4(), _attempt()
        )
        is None
    )


def test_unavailable_custody_denies_ordinary_changes_and_gaps_mandatory_ones() -> None:
    connection = cast(Connection, _Connection())
    capture = _capture("/nonexistent/child-profile.json")
    attempt = _attempt()
    subject = UUID(attempt.actionId)
    # A never-mandatory change cannot be smuggled through custody outage.
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        capture.prepare(connection, "attempt_prepared", subject, uuid4(), attempt, mandatory=True)
    # An ordinary change fails closed when custody (here, its profile) is unavailable.
    with pytest.raises(ServiceFault):
        capture.prepare(connection, "attempt_prepared", subject, uuid4(), attempt)

    decision = ProviderDecisionState(
        requesterId=_id(), requestId=_id(), messageSha256="c" * 64, decision="pending", revision=1
    )
    key = uuid4()
    # The always-mandatory flag is applied even when the caller omits it.
    prepared = capture.prepare(
        connection,
        "request_withdrawn",
        provider_decision_subject(decision.requesterId, decision.requestId),
        key,
        decision,
    )
    assert isinstance(prepared, PreparedChild)
    assert prepared.mandatory and prepared.receipt is None and prepared.key == key
    withdrawn = decision.model_copy(
        update={
            "decision": "withdrawn",
            "revision": 2,
            "decidedAt": LATER,
            "withdrawalRecorded": True,
        }
    )
    recorder = cast(_Connection, connection)
    recorder.statements.clear()
    capture.save(connection, prepared, withdrawn)
    assert len(recorder.statements) == 1
    sql, parameters = recorder.statements[0]
    assert "recovery_child_gaps" in sql
    assert parameters == {
        "family": "work_tasks",
        "subject": provider_decision_subject(decision.requesterId, decision.requestId),
        "change": key,
    }
    # A gap never hides a result that is not the prepared restriction.
    with pytest.raises(ServiceFault, match="^journal_invalid_request$"):
        capture.save(connection, prepared, decision.model_copy(update={"revision": 2}))


def test_child_history_scan_is_bounded_and_denies_rather_than_truncating() -> None:
    from mycelial.services.recovery_child_changes import MAX_HISTORY_SUBJECTS

    connection = cast(Connection, _Connection())
    capture = _capture("/nonexistent/child-profile.json")
    capture.require_child_history(connection, [])
    too_many: list[tuple[Any, UUID]] = [("work_attempts", uuid4())] * (MAX_HISTORY_SUBJECTS + 1)
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$"):
        capture.require_child_history(connection, too_many)
    # Inactive capture keeps legacy behaviour without touching storage.
    idle = _Connection()
    _capture(None).require_child_history(cast(Connection, idle), too_many)
    assert len(idle.statements) == 1


def test_expiry_may_rearm_intent_only_with_its_original_reason_and_clock() -> None:
    task = TaskCancellationState(
        taskId=_id(),
        requesterId=_id(),
        requestId=_id(),
        revision=2,
        lifecycle="open",
        cancellationState="unconfirmed",
        reason="owner_cancelled",
        cancellationUpdatedAt=NOW,
        childrenStopState="unconfirmed",
        updatedAt=NOW,
    )
    plan = _plan("task_cancel_requested", task)
    rearmed = task.model_copy(
        update={"revision": 3, "lifecycle": "expired", "cancellationState": "requested"}
    )
    plan.validate_completion(rearmed)
    with pytest.raises(ValueError, match="child_cancellation_request"):
        plan.validate_completion(rearmed.model_copy(update={"reason": "deadline_elapsed"}))
    with pytest.raises(ValueError, match="child_cancellation_request"):
        plan.validate_completion(rearmed.model_copy(update={"cancellationUpdatedAt": LATER}))


def test_withdrawal_closure_records_whether_a_tombstone_exists() -> None:
    decision = ProviderDecisionState(
        requesterId=_id(), requestId=_id(), messageSha256="c" * 64, decision="pending", revision=1
    )
    plan = _plan("request_withdrawn", decision)
    closed = decision.model_copy(update={"decision": "withdrawn", "revision": 2, "decidedAt": NOW})
    plan.validate_completion(closed)
    plan.validate_completion(closed.model_copy(update={"withdrawalRecorded": True}))
    with pytest.raises(ValueError, match="child_provider_withdrawal"):
        plan.validate_completion(closed.model_copy(update={"decision": "expired"}))


def test_provider_decision_subject_binds_requester_and_request() -> None:
    requester, other, request = _id(), _id(), _id()
    subject = provider_decision_subject(requester, request)
    assert subject == provider_decision_subject(UUID(requester), UUID(request))
    assert subject.version == 4 and str(subject) not in {requester, request}
    assert subject != provider_decision_subject(other, request)
    assert subject != provider_decision_subject(request, requester)
    decision = ProviderDecisionState(
        requesterId=requester,
        requestId=request,
        messageSha256="c" * 64,
        decision="pending",
        revision=1,
    )
    with pytest.raises(ValidationError, match="child_subject_mismatch"):
        _plan("request_withdrawn", decision, subjectId=request)
    assert _plan("request_withdrawn", decision).subjectId == str(subject)


def test_relay_charge_has_an_owner_and_keeps_an_earlier_owner() -> None:
    """Ticket 64: an unattended expiry must not charge storage without an owner."""
    receipt = cast(Any, SimpleNamespace(transactionId=str(uuid4()), bindingSha256="d" * 64))
    store = SimpleNamespace(settings=SimpleNamespace(instance_id=str(uuid4())))

    def collector() -> tuple[Connection, QuotaCaptureTransaction]:
        quota = QuotaCaptureTransaction(cast(Any, SimpleNamespace(store=store)))
        return cast(Connection, SimpleNamespace(info={QUOTA_CAPTURE: quota})), quota

    # A retry must join its own reservation, so the owner is the exact child intent.
    for _ in range(2):
        connection, quota = collector()
        bind_child_quota(connection, receipt)
        assert quota._owner == QuotaOwner(UUID(receipt.transactionId), "d" * 64)
    # The command or message that already owns the transaction stays its owner.
    connection, quota = collector()
    bind_quota_owner(connection, command := uuid4(), "e" * 64)
    bind_child_quota(connection, receipt)
    assert quota._owner == QuotaOwner(command, "e" * 64)
    # Without accounting capture there is nothing to own.
    bind_child_quota(cast(Connection, SimpleNamespace(info={})), receipt)


@pytest.mark.parametrize(
    ("mandatory", "code", "attempts"),
    [
        (True, "journal_capture_pending", 2),
        (False, "journal_capture_pending", 1),
        (True, "journal_conflict", 1),
    ],
)
def test_only_a_mandatory_charge_finishes_the_quota_change_before_it(
    monkeypatch: pytest.MonkeyPatch, mandatory: bool, code: str, attempts: int
) -> None:
    """Ticket 64: a mandatory charge that meets a committed change leaves no gap."""
    calls: list[str] = []
    closing: list[bool] = []
    completed: list[tuple[str, str]] = []

    class Client:
        """Refuse the reservation until the earlier relay is complete in custody."""

        def __init__(self, path: str, *, deadline: float) -> None:
            assert (path, deadline) == ("profile", 5.0)

        def __enter__(self) -> Client:
            return self

        def __exit__(self, *_: object) -> None:
            return None

        def commit_intent(self, intent: str, capsule: str) -> None:
            completed.append((intent, capsule))

    earlier = uuid4()

    class Rows:
        """Allow only the read of unpublished quota relays on the caller's connection."""

        def execute(self, statement: object, parameters: dict[str, Any]) -> Any:
            assert "terminal_receipt IS NULL" in str(statement) and parameters == {"limit": 16}
            return SimpleNamespace(scalars=lambda: SimpleNamespace(all=lambda: [earlier]))

    monkeypatch.setattr(recovery_accounting_changes, "JournalClient", Client)
    # A stop command may hold the only control connection, so no pool is available here.
    capture = AccountingCapture(cast(Any, SimpleNamespace()))
    profile, intent = (
        cast(Any, SimpleNamespace(path="profile")),
        cast(Any, SimpleNamespace(plan=SimpleNamespace(family="storage_usage"))),
    )
    relay = SimpleNamespace(intent="earlier", capsule="capsule", terminal=None)
    monkeypatch.setattr(capture, "_load_exact", lambda _, key: {earlier: (profile, relay)}[key])

    def reserve(_: object, selected: str, __: float) -> tuple[str, str]:
        calls.append(selected)
        if not completed:
            raise ServiceFault(code)
        return "plan", "receipt"

    monkeypatch.setattr(capture, "_reserve_attempt", reserve)

    def refuse_to_close(*_: object) -> bool:
        closing.append(True)
        return False

    # Custody has no open reservation of an interrupted change.
    monkeypatch.setattr(capture, "_close_interrupted", refuse_to_close)
    connection = cast(Connection, Rows())
    if attempts == 2:
        receipt: object = capture._reserve(connection, profile, intent, 5.0, mandatory=mandatory)
        assert receipt == ("plan", "receipt")
        assert completed == [("earlier", "capsule")]
    else:
        with pytest.raises(ServiceFault, match=f"^{code}$"):
            capture._reserve(connection, profile, intent, 5.0, mandatory=mandatory)
        assert not completed
    assert calls == [intent] * attempts
    assert bool(closing) == (not mandatory)
