"""Closed source facts for independently retained child-task transitions (ticket 46).

Every state in this module is deliberately narrow. It carries only UUIDs,
SHA-256 digests, integer revisions and counters, closed literal states or
reason codes and explicit UTC clocks. Protocol message bodies, decision
metadata, contracts, policy definitions, credentials and free-text
explanations (for example a provider ``decline.message``) stay in their
protected owners and are never accepted here: ``extra="forbid"`` and strict
typing reject them during validation.

Each operation maps to exactly one journal entity family and one state kind.
The mapping is frozen by the ticket 46 child matrix (R1-R4, N1-N5, S1-S4).
"""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Annotated, Literal, Self
from uuid import UUID, uuid5

import rfc8785
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

ChildOperation = Literal[
    "attempt_started",  # R1: WorkRequester.start inserts the first outgoing attempt.
    "attempt_retry_authorized",  # R2: WorkRequester.retry authorizes a distinct request.
    "attempt_prepared",  # R3: WorkRequester.advance moves preparing -> prepared.
    "child_bound",  # R4: the child branch of start binds the parent task to the child.
    "dispatch_claimed",  # N1: WorkRequester._send records the spent dispatch claim.
    "decision_observed",  # N2: WorkRequester.advance records the provider decision.
    "provider_decision_closed",  # N3: provider WorkStore._close declined/expired.
    "request_withdrawn",  # N3: provider WorkStore._receive_withdrawal.
    "goal_work_changed",  # N4: root GoalWorkStore/GoalWorkTracker controls.
    "child_stop_intent",  # N5: DelegationTracker.reconcile stop intent.
    "child_observed",  # S1: DelegationTracker.reconcile observed child.
    "task_cancel_requested",  # S2: TaskCancellation.request and expiry intent.
    "task_cancel_settled",  # S3: TaskCancellation.confirm/children_state/settle_pending.
    "root_child_observed",  # S4: GoalWorkTracker._observe.
]
ChildFamily = Literal["work_attempts", "work_tasks", "goal_work"]
ChildKind = Literal[
    "attempt", "parent_binding", "provider_decision", "goal_work", "delegation", "task_cancellation"
]
MandatoryRule = Literal["always", "conditional", "never"]

# Stable change keys may be UUIDv5 derivations for an irreversible exact retry.
ChildChangeId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[45][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
# Protocol and journal entity identities are UUIDv4 only.
ChildId = Annotated[
    str, Field(pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
]
ChildDigest = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
_Counter = Annotated[int, Field(ge=0, le=2**53 - 1)]
_Revision = Annotated[int, Field(ge=0, le=2**53 - 1)]

# Canonical size bounds. The relay table check (24 KiB) exceeds the capsule bound
# with room for the JSON wrapper, so a valid capsule can always be stored.
MAX_PLAN_BYTES = 8192
MAX_CAPSULE_BYTES = 16384


def _utc_clock(value: str) -> str:
    """Accept only an explicit UTC ISO-8601 instant; never a local or naive clock."""
    if datetime.fromisoformat(value).utcoffset() != timedelta(0):
        raise ValueError("child_clock_requires_utc")
    return value


ChildClock = Annotated[str, Field(min_length=20, max_length=40), AfterValidator(_utc_clock)]


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value)


class _ChildFacts(BaseModel):
    """Reject unknown fields, coercion and mutation after validation."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class AttemptSearchFacts(_ChildFacts):
    """Requester search facts that bound retries, counts and original deadlines."""

    state: Literal[
        "pending", "seeking", "accepted", "uncertain", "unfulfilled", "approval_required"
    ]
    candidateCount: _Counter = Field(le=4096)
    requestCount: _Counter = Field(le=4096)
    attemptsUsed: _Counter = Field(le=4096)
    startedAt: ChildClock
    acceptBy: ChildClock
    inputDueBy: ChildClock
    completeBy: ChildClock
    retryOf: ChildId | None = None
    retryStartedAt: ChildClock | None = None
    retryContractSha256: ChildDigest | None = None
    retryCheckExpiresAt: ChildClock | None = None
    retryProviderId: ChildId | None = None

    @model_validator(mode="after")
    def ordered(self) -> Self:
        """Keep original deadlines ordered and retry facts complete together."""
        if not (
            _instant(self.startedAt)
            <= _instant(self.acceptBy)
            <= _instant(self.inputDueBy)
            <= _instant(self.completeBy)
        ):
            raise ValueError("child_search_clock_order")
        if (self.retryOf is None) != (self.retryStartedAt is None) or (
            self.retryOf is None
            and (
                self.retryContractSha256 is not None
                or self.retryCheckExpiresAt is not None
                or self.retryProviderId is not None
            )
        ):
            raise ValueError("child_retry_facts_incomplete")
        return self


class AttemptState(_ChildFacts):
    """Requester outgoing attempt identity, preparation, dispatch and decision facts."""

    kind: Literal["attempt"] = "attempt"
    actionId: ChildId
    requestId: ChildId
    providerId: ChildId
    goalId: ChildId
    operationId: ChildId
    scopeId: ChildId
    rootGoalAgentId: ChildId
    rootGoalId: ChildId
    parentTaskId: ChildId | None = None
    state: Literal["preparing", "prepared", "uncertain", "accepted", "declined"]
    messageSha256: ChildDigest
    policyActivationId: ChildId
    policyRevision: _Revision
    search: AttemptSearchFacts
    allocationId: ChildId | None = None
    termsSha256: ChildDigest | None = None
    approvalId: ChildId | None = None
    claimId: ChildId | None = None
    dispatchedAt: ChildClock | None = None
    attemptCharged: bool = False
    taskId: ChildId | None = None
    decision: Literal["accepted", "declined", "expired", "withdrawn", "uncertain"] | None = None
    decisionRevision: _Revision | None = None
    decisionAuthenticated: bool = False

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Tie each closed attempt state to the facts it requires."""
        if self.state != "preparing" and (self.allocationId is None or self.termsSha256 is None):
            raise ValueError("child_attempt_prepared_facts")
        if (self.claimId is None) != (self.dispatchedAt is None) or (
            self.attemptCharged != (self.claimId is not None)
        ):
            raise ValueError("child_attempt_claim_facts")
        if self.state in {"uncertain", "accepted", "declined"} and self.claimId is None:
            raise ValueError("child_attempt_claim_required")
        if (self.state == "accepted") != (self.taskId is not None) or (
            self.state == "accepted" and self.decision != "accepted"
        ):
            raise ValueError("child_attempt_task_facts")
        if self.state == "declined" and self.decision not in {"declined", "expired", "withdrawn"}:
            raise ValueError("child_attempt_decline_facts")
        if self.decisionAuthenticated and self.decision in {None, "uncertain"}:
            raise ValueError("child_attempt_decision_authentication")
        return self


class ParentBindingState(_ChildFacts):
    """Parent task binding to a delegated child with inherited deadline and limits."""

    kind: Literal["parent_binding"] = "parent_binding"
    parentTaskId: ChildId
    parentRevision: _Revision
    parentAcceptanceTransactionId: ChildChangeId
    inheritedLimitsSha256: ChildDigest
    parentCompleteBy: ChildClock
    childrenStopState: Literal["none", "confirmed", "unconfirmed"]
    childActionId: ChildId | None = None
    childRequestId: ChildId | None = None
    childCompleteBy: ChildClock | None = None

    @model_validator(mode="after")
    def inherited(self) -> Self:
        """Refuse any child deadline later than the parent deadline."""
        if (self.childActionId is None) != (self.childRequestId is None) or (
            (self.childActionId is None) != (self.childCompleteBy is None)
        ):
            raise ValueError("child_binding_incomplete")
        if self.childCompleteBy is not None and _instant(self.childCompleteBy) > _instant(
            self.parentCompleteBy
        ):
            raise ValueError("child_binding_deadline_extended")
        return self


# Dedicated namespace for provider-decision journal subjects (ticket 46, N3).
PROVIDER_DECISION_NAMESPACE = UUID("6f1d3c2a-9b4e-4f7a-8c1d-2e5b7a9c0d43")


def provider_decision_subject(requester: str | UUID, request: str | UUID) -> UUID:
    """Name one provider decision by its full (requester, request) key.

    ``control.work_requests`` is keyed by both identities, and a requester
    chooses its own request IDs. Keying the journal subject by the request ID
    alone would let one authenticated peer pick another requester's request ID
    and block that requester's decisions with a pending change or gap. The
    subject is a deterministic UUIDv5 over both canonical identities, re-shaped
    as a UUIDv4 because journal entity identities accept only version 4.
    """
    derived = uuid5(PROVIDER_DECISION_NAMESPACE, f"{UUID(str(requester))}/{UUID(str(request))}")
    return UUID(bytes=derived.bytes, version=4)


class ProviderDecisionState(_ChildFacts):
    """Provider-side request decision; its subject is ``provider_decision_subject``."""

    kind: Literal["provider_decision"] = "provider_decision"
    requesterId: ChildId
    requestId: ChildId
    messageSha256: ChildDigest
    decision: Literal["pending", "accepted", "declined", "withdrawn", "expired"]
    declineCode: (
        Literal[
            "busy", "contract_unavailable", "policy_denied", "deadline_elapsed", "invalid_request"
        ]
        | None
    ) = None
    revision: _Revision
    decidedAt: ChildClock | None = None
    taskId: ChildId | None = None
    withdrawalRecorded: bool = False

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Mirror the RequestDecision contract without its free-text fields."""
        if (self.decision == "declined") != (self.declineCode is not None):
            raise ValueError("child_decision_decline_code")
        if (self.decision == "pending") != (self.decidedAt is None):
            raise ValueError("child_decision_clock")
        if (self.decision == "accepted") != (self.taskId is not None):
            raise ValueError("child_decision_task")
        if self.withdrawalRecorded and self.decision != "withdrawn":
            raise ValueError("child_decision_withdrawal")
        return self


class GoalWorkState(_ChildFacts):
    """Root-side goal work controls and the root's observed child task."""

    kind: Literal["goal_work"] = "goal_work"
    actionId: ChildId
    goalId: ChildId
    requestId: ChildId
    providerId: ChildId
    revision: _Revision
    requestState: Literal["not_sent", "uncertain", "declined", "withdrawn", "expired", "accepted"]
    withdrawalState: Literal["none", "requested", "confirmed", "accepted"]
    cancellationState: Literal["none", "requested", "confirmed", "unconfirmed"]
    availability: Literal["unknown", "available", "unavailable"]
    withdrawMessageId: ChildId | None = None
    cancelMessageId: ChildId | None = None
    taskId: ChildId | None = None
    taskLifecycle: Literal["open", "completed", "failed", "cancelled", "expired"] | None = None
    childrenStopState: Literal["none", "confirmed", "unconfirmed"] | None = None
    externalEffectState: Literal["none", "unknown", "confirmed_applied"] | None = None
    providerRevision: _Revision | None = None
    providerSha256: ChildDigest | None = None

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Keep provider observation facts paired and stop messages typed."""
        if (self.providerRevision is None) != (self.providerSha256 is None):
            raise ValueError("child_goal_work_provider_facts")
        # A stop is recorded before its message exists (goal close persists the
        # withdrawal state; reconciliation later persists the fixed envelope),
        # and an unsent request is withdrawn without any message. A persisted
        # message ID therefore implies the stop, not the reverse.
        if self.withdrawMessageId is not None and self.withdrawalState == "none":
            raise ValueError("child_goal_work_withdraw_message")
        if self.cancelMessageId is not None and self.cancellationState == "none":
            raise ValueError("child_goal_work_cancel_message")
        return self

    def restricts(self) -> bool:
        """Report whether this state closes or stops the root-side request."""
        return (
            self.requestState in {"declined", "withdrawn", "expired"}
            or self.withdrawalState != "none"
            or self.cancellationState != "none"
        )


class DelegationState(_ChildFacts):
    """A parent task's view of one delegated child attempt."""

    kind: Literal["delegation"] = "delegation"
    parentTaskId: ChildId
    actionId: ChildId
    requestId: ChildId
    providerId: ChildId
    claimed: bool
    stopKind: Literal["none", "work.withdraw", "task.cancel"]
    stopMessageId: ChildId | None = None
    childState: Literal["accepted", "finished", "never_accepted", "uncertain"] | None = None
    childTaskId: ChildId | None = None
    childExternalEffectState: Literal["none", "unknown", "confirmed_applied"] | None = None
    rootReconciled: bool = False
    providerRevision: _Revision | None = None
    # Closed digest of the provider task view at ``providerRevision`` so a
    # conflicting observation at an equal revision is rejected (S1).
    providerSha256: ChildDigest | None = None

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Only a local no-claim fact establishes never_accepted without a decision."""
        if (self.providerRevision is None) != (self.providerSha256 is None):
            raise ValueError("child_delegation_provider_facts")
        if (self.stopKind == "none") != (self.stopMessageId is None):
            raise ValueError("child_delegation_stop_message")
        if self.stopKind == "task.cancel" and self.childTaskId is None:
            raise ValueError("child_delegation_cancel_task")
        if self.childState in {"accepted", "finished"} and self.childTaskId is None:
            raise ValueError("child_delegation_task")
        return self


class TaskCancellationState(_ChildFacts):
    """Provider task lifecycle, cancellation intent and descendant stop aggregate."""

    kind: Literal["task_cancellation"] = "task_cancellation"
    taskId: ChildId
    requesterId: ChildId
    requestId: ChildId
    revision: _Revision
    lifecycle: Literal["open", "completed", "failed", "cancelled", "expired"]
    cancellationState: Literal["none", "requested", "confirmed", "unconfirmed"]
    reason: (
        Literal[
            "owner_cancelled",
            "requester_cancelled",
            "goal_cancelled",
            "security_restricted",
            "input_missing",
            "deadline_elapsed",
            "content_expired",
            "legacy_cancelled",
        ]
        | None
    ) = None
    cancellationUpdatedAt: ChildClock
    childrenStopState: Literal["none", "confirmed", "unconfirmed"]
    updatedAt: ChildClock

    @model_validator(mode="after")
    def consistent(self) -> Self:
        """Require a closed reason for intent and stopped children for cancelled tasks."""
        if (self.cancellationState == "none") != (self.reason is None):
            raise ValueError("child_cancellation_reason")
        if self.lifecycle == "cancelled" and (
            self.cancellationState != "confirmed"
            or self.childrenStopState not in {"none", "confirmed"}
        ):
            raise ValueError("child_cancellation_settlement")
        return self


ChildState = Annotated[
    AttemptState
    | ParentBindingState
    | ProviderDecisionState
    | GoalWorkState
    | DelegationState
    | TaskCancellationState,
    Field(discriminator="kind"),
]

# Frozen operation catalogue: (family, kind, mandatory rule, requires a before state).
CHILD_OPERATIONS: dict[ChildOperation, tuple[ChildFamily, ChildKind, MandatoryRule, bool]] = {
    "attempt_started": ("work_attempts", "attempt", "never", False),
    "attempt_retry_authorized": ("work_attempts", "attempt", "never", True),
    "attempt_prepared": ("work_attempts", "attempt", "never", True),
    "child_bound": ("work_tasks", "parent_binding", "never", True),
    "dispatch_claimed": ("work_attempts", "attempt", "never", True),
    "decision_observed": ("work_attempts", "attempt", "never", True),
    "provider_decision_closed": ("work_tasks", "provider_decision", "always", True),
    "request_withdrawn": ("work_tasks", "provider_decision", "always", True),
    "goal_work_changed": ("goal_work", "goal_work", "conditional", True),
    "child_stop_intent": ("work_attempts", "delegation", "always", True),
    "child_observed": ("work_attempts", "delegation", "conditional", True),
    "task_cancel_requested": ("work_tasks", "task_cancellation", "always", True),
    "task_cancel_settled": ("work_tasks", "task_cancellation", "never", True),
    "root_child_observed": ("goal_work", "goal_work", "never", True),
}


def mandatory_rule(operation: ChildOperation) -> MandatoryRule:
    """Return whether an operation is always, conditionally or never a mandatory restriction."""
    return CHILD_OPERATIONS[operation][2]


def _canonical_size(model: BaseModel) -> int:
    return len(rfc8785.dumps(model.model_dump(mode="json", exclude_none=True)))


class ChildChangePlan(BaseModel):
    """Bind a child-task source operation to its identity and pre-mutation state.

    ``mandatory`` is part of the signed plan so a reader can tell that the change
    was a restriction (withdrawal, expiry, cancellation intent, ``never_accepted``
    or goal close) that committed even if custody was unavailable.
    """

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)

    operation: ChildOperation
    changeId: ChildChangeId
    subjectId: ChildId
    mandatory: bool
    approvalId: ChildId | None = Field(default=None, exclude_if=lambda value: value is None)
    before: ChildState | None
    proposal: ChildState | None = Field(default=None, exclude_if=lambda value: value is None)

    @property
    def family(self) -> ChildFamily:
        """Return the single journal family granted to this operation."""
        return CHILD_OPERATIONS[self.operation][0]

    @property
    def kind(self) -> ChildKind:
        """Return the closed state kind recorded for this operation."""
        return CHILD_OPERATIONS[self.operation][1]

    @property
    def scopes(self) -> list[Literal["action", "child"]]:
        """Return the child scope; approval consumption is ticket 45's action capsule."""
        return ["action", "child"] if self.approvalId is not None else ["child"]

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Reject foreign snapshots, mismatched subjects and wrong mandatory flags."""
        _, kind, rule, requires_before = CHILD_OPERATIONS[self.operation]
        if (rule == "always" and not self.mandatory) or (rule == "never" and self.mandatory):
            raise ValueError("child_mandatory_flag")
        if (self.before is None) == requires_before:
            raise ValueError("child_before_required")
        if self.before is not None:
            if self.before.kind != kind:
                raise ValueError("child_before_type")
            if _subject(self.before) != self.subjectId:
                raise ValueError("child_subject_mismatch")
        if self.approvalId is not None:
            # Ticket 45's action capsule is the only record of an approval
            # consumption, so a child plan never claims the action scope or
            # consumes an approval a second time.
            raise ValueError("child_approval_scope")
        if _canonical_size(self) > MAX_PLAN_BYTES:
            raise ValueError("child_plan_too_large")
        if self.proposal is not None:
            self.validate_completion(self.proposal)
        return self

    def validate_completion(self, after: ChildState) -> None:
        """Keep the recorded result in the same closed family and monotone history."""
        if after.kind != self.kind:
            raise ValueError("child_after_type")
        if _subject(after) != self.subjectId:
            raise ValueError("child_subject_mismatch")
        if self.proposal is not None and after != self.proposal:
            raise ValueError("child_proposal_mismatch")
        if self.mandatory and mandatory_rule(self.operation) == "conditional":
            restricts = (
                after.restricts()
                if isinstance(after, GoalWorkState)
                else isinstance(after, DelegationState) and after.childState == "never_accepted"
            )
            if not restricts:
                raise ValueError("child_mandatory_without_restriction")
        before = self.before
        if isinstance(after, AttemptState):
            _validate_attempt(self.operation, before, after, self.approvalId)
        elif isinstance(after, ParentBindingState) and isinstance(before, ParentBindingState):
            _validate_binding(before, after)
        elif isinstance(after, ProviderDecisionState) and isinstance(before, ProviderDecisionState):
            _validate_provider_decision(self.operation, before, after)
        elif isinstance(after, GoalWorkState) and isinstance(before, GoalWorkState):
            _validate_goal_work(self.operation, before, after)
        elif isinstance(after, DelegationState) and isinstance(before, DelegationState):
            _validate_delegation(self.operation, before, after)
        elif isinstance(after, TaskCancellationState) and isinstance(before, TaskCancellationState):
            _validate_cancellation(self.operation, before, after)
        else:
            raise ValueError("child_before_type")


def _subject(state: ChildState) -> str:
    """Name the single owning row that a state describes."""
    if isinstance(state, (AttemptState, GoalWorkState, DelegationState)):
        return state.actionId
    if isinstance(state, ParentBindingState):
        return state.parentTaskId
    if isinstance(state, ProviderDecisionState):
        return str(provider_decision_subject(state.requesterId, state.requestId))
    return state.taskId


_ATTEMPT_IDENTITY = (
    "actionId",
    "requestId",
    "providerId",
    "goalId",
    "operationId",
    "scopeId",
    "rootGoalAgentId",
    "rootGoalId",
    "parentTaskId",
)
_ORIGINAL_CLOCKS = ("startedAt", "acceptBy", "inputDueBy", "completeBy")


def _validate_attempt(
    operation: ChildOperation,
    before: ChildState | None,
    after: AttemptState,
    approval: str | None,
) -> None:
    if before is None:
        if operation != "attempt_started" or after.state != "preparing" or after.claimId:
            raise ValueError("child_attempt_start")
        return
    if not isinstance(before, AttemptState):
        raise ValueError("child_before_type")
    if any(getattr(before, name) != getattr(after, name) for name in _ATTEMPT_IDENTITY):
        raise ValueError("child_attempt_identity")
    prior, search = before.search, after.search
    if any(getattr(prior, name) != getattr(search, name) for name in _ORIGINAL_CLOCKS):
        raise ValueError("child_attempt_original_clock")
    if (
        operation != "attempt_retry_authorized"
        and prior.retryStartedAt is not None
        and (prior.retryStartedAt != search.retryStartedAt or prior.retryOf != search.retryOf)
    ):
        raise ValueError("child_attempt_retry_clock")
    if search.candidateCount < prior.candidateCount or search.requestCount < prior.requestCount:
        raise ValueError("child_attempt_counter_regression")
    if before.claimId is not None and (
        after.claimId != before.claimId or after.dispatchedAt != before.dispatchedAt
    ):
        raise ValueError("child_attempt_claim_immutable")
    used = search.attemptsUsed - prior.attemptsUsed
    if operation == "attempt_retry_authorized":
        # A later retry binds the attempt it replaces and never moves its clock back.
        if (
            search.state != "seeking"
            or search.retryOf != before.requestId
            or search.retryStartedAt is None
            or (
                prior.retryStartedAt is not None
                and _instant(search.retryStartedAt) < _instant(prior.retryStartedAt)
            )
            or used != 0
            or after != before.model_copy(update={"search": search})
        ):
            raise ValueError("child_attempt_retry")
    elif operation == "attempt_prepared":
        if (
            before.state != "preparing"
            or after.state != "prepared"
            or used != 0
            or after.policyActivationId != before.policyActivationId
        ):
            raise ValueError("child_attempt_prepare")
    elif operation == "dispatch_claimed":
        if (
            before.state != "prepared"
            or before.claimId is not None
            or after.state != "uncertain"
            or after.claimId is None
            or used != 1
            or after.termsSha256 != before.termsSha256
            or after.approvalId != before.approvalId
            or approval is not None
        ):
            raise ValueError("child_attempt_dispatch")
    elif operation == "decision_observed":
        if before.claimId is None or after.termsSha256 != before.termsSha256:
            raise ValueError("child_attempt_decision")
        # A timeout or missing decision never declines or refunds a spent attempt.
        refunded = (
            used == -1
            and after.state == "declined"
            and after.decisionAuthenticated
            and after.decision in {"declined", "expired", "withdrawn"}
        )
        if used not in {0, -1} or (used == -1 and not refunded):
            raise ValueError("child_attempt_refund")
        if after.state == "declined" and not after.decisionAuthenticated:
            raise ValueError("child_attempt_unauthenticated_decline")
        if (
            before.decisionRevision is not None
            and after.decisionRevision is not None
            and after.decisionRevision < before.decisionRevision
        ):
            raise ValueError("child_attempt_decision_regression")
    else:
        raise ValueError("child_attempt_operation")


def _validate_binding(before: ParentBindingState, after: ParentBindingState) -> None:
    if (
        after.parentRevision != before.parentRevision + 1
        or after.parentAcceptanceTransactionId != before.parentAcceptanceTransactionId
        or after.inheritedLimitsSha256 != before.inheritedLimitsSha256
        or after.parentCompleteBy != before.parentCompleteBy
        or after.childActionId is None
    ):
        raise ValueError("child_binding_change")


def _validate_provider_decision(
    operation: ChildOperation, before: ProviderDecisionState, after: ProviderDecisionState
) -> None:
    if (
        before.decision != "pending"
        or after.requesterId != before.requesterId
        or after.messageSha256 != before.messageSha256
        or after.revision != before.revision + 1
    ):
        raise ValueError("child_provider_decision_change")
    if operation == "request_withdrawn":
        # ``withdrawalRecorded`` reports whether the bounded tombstone exists. A
        # withdrawal whose history capture was unavailable closes the request
        # without a new tombstone, and that closure must still commit.
        if after.decision != "withdrawn":
            raise ValueError("child_provider_withdrawal")
    elif after.decision not in {"declined", "expired"}:
        raise ValueError("child_provider_negative_decision")


def _validate_goal_work(
    operation: ChildOperation, before: GoalWorkState, after: GoalWorkState
) -> None:
    if (
        (after.goalId, after.requestId, after.providerId)
        != (before.goalId, before.requestId, before.providerId)
        or after.revision < before.revision
        or (
            before.withdrawMessageId is not None
            and after.withdrawMessageId != before.withdrawMessageId
        )
        or (before.cancelMessageId is not None and after.cancelMessageId != before.cancelMessageId)
        or (before.taskId is not None and after.taskId != before.taskId)
    ):
        raise ValueError("child_goal_work_change")
    if before.providerRevision is not None and (
        after.providerRevision is None
        or after.providerRevision < before.providerRevision
        or (
            after.providerRevision == before.providerRevision
            and after.providerSha256 != before.providerSha256
        )
    ):
        # Out-of-order reads keep the newer proof; an equal conflicting revision fails.
        raise ValueError("child_goal_work_provider_regression")
    if operation == "root_child_observed" and after.providerRevision is None:
        raise ValueError("child_goal_work_observation_required")


def _validate_delegation(
    operation: ChildOperation, before: DelegationState, after: DelegationState
) -> None:
    if (
        (after.parentTaskId, after.requestId, after.providerId)
        != (before.parentTaskId, before.requestId, before.providerId)
        or (before.claimed and not after.claimed)
        or (before.childTaskId is not None and after.childTaskId != before.childTaskId)
    ):
        raise ValueError("child_delegation_change")
    if after.childState == "never_accepted" and before.childState != "never_accepted":
        if operation == "child_stop_intent" and after.claimed:
            # Stop intent may record never_accepted only from the local no-claim fact.
            raise ValueError("child_delegation_claimed")
    if operation == "child_stop_intent":
        if after.stopKind == "none" and after.childState != "never_accepted":
            raise ValueError("child_delegation_stop_intent")
    elif before.providerRevision is not None and (
        after.providerRevision is None or after.providerRevision < before.providerRevision
    ):
        raise ValueError("child_delegation_revision_regression")
    if (
        before.providerRevision is not None
        and after.providerRevision == before.providerRevision
        and after.providerSha256 != before.providerSha256
    ):
        # An equal provider revision with a different view digest is a conflict.
        raise ValueError("child_delegation_revision_conflict")


def _validate_cancellation(
    operation: ChildOperation, before: TaskCancellationState, after: TaskCancellationState
) -> None:
    if (
        (after.requesterId, after.requestId) != (before.requesterId, before.requestId)
        or after.revision < before.revision
        or _instant(after.updatedAt) < _instant(before.updatedAt)
    ):
        raise ValueError("child_cancellation_change")
    if operation == "task_cancel_requested":
        # Expiry may re-arm an existing intent, but only with its original
        # closed reason and first intent clock.
        rearmed = (
            before.cancellationState != "none"
            and after.reason == before.reason
            and after.cancellationUpdatedAt == before.cancellationUpdatedAt
        )
        if (
            (before.cancellationState != "none" and not rearmed)
            or after.cancellationState != "requested"
            or after.revision != before.revision + 1
        ):
            raise ValueError("child_cancellation_request")
        return
    # Settlement keeps the original reason and its first intent clock ordering.
    if (
        before.cancellationState == "none"
        or after.cancellationState == "none"
        or after.reason != before.reason
        or _instant(after.cancellationUpdatedAt) < _instant(before.cancellationUpdatedAt)
    ):
        raise ValueError("child_cancellation_settlement")
