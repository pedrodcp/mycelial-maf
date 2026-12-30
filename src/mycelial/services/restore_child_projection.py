"""Replay child work: requests, accepted tasks, stops and observed children.

A used request or task identity stays used. A stop request stays, and a stop without
signed proof stays unconfirmed. Nothing here starts, sends or accepts work.
"""

from __future__ import annotations

import copy
from functools import partial
from typing import Any

from mycelial.services.recovery_action_change_base import RequesterActionChangePlan
from mycelial.services.recovery_capacity_accounting_types import CapacityAccountingState
from mycelial.services.recovery_child_change_types import (
    AttemptSearchFacts,
    AttemptState,
    ChildOperation,
    DelegationState,
    GoalWorkState,
    ParentBindingState,
    ProviderDecisionState,
    TaskCancellationState,
)
from mycelial.services.recovery_journal import (
    ActionChangeCapsule,
    ApprovedTaskAcceptedCapsule,
    ChildChangeCapsule,
    SessionChangeCapsule,
    TaskAcceptedCapsule,
    WorkerLaunchClaimedCapsule,
    WorkerStoppedCapsule,
)
from mycelial.services.recovery_session_change_types import JobChannelState
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_row_replay import Row as _Row
from mycelial.services.restore_row_replay import RowReplay, intent_order
from mycelial.services.restore_row_replay import restore_conflict as _conflict
from mycelial.services.restore_session_projection import (
    StoppedCapsules,
    capacity_state,
    replays_session,
)

ACCEPTED_CAPSULE_TYPES = (TaskAcceptedCapsule, ApprovedTaskAcceptedCapsule)
CHILD_CAPSULE_TYPES = (*ACCEPTED_CAPSULE_TYPES, ChildChangeCapsule)
_KEYS: dict[str, tuple[str, ...]] = {
    "goal_work": ("action_id",),
    "work_attempts": ("action_id",),
    "work_requests": ("requester_id", "request_id"),
    "work_searches": ("goal_id", "operation_id"),
    "work_tasks": ("task_id",),
    "work_withdrawals": ("requester_id", "request_id"),
}
_ATTEMPT_RANK = {"preparing": 0, "prepared": 1, "uncertain": 2, "accepted": 3, "declined": 3}
_CHILD_RANK = {None: 0, "uncertain": 1, "accepted": 2, "finished": 3, "never_accepted": 3}
_EFFECT_RANK = {None: 0, "none": 1, "unknown": 2, "confirmed_applied": 3}
_CLOSED_SEARCH = frozenset({"accepted", "unfulfilled", "withdrawn", "expired"})
_CLOCKS = ("startedAt", "acceptBy", "inputDueBy", "completeBy")
_COUNTERS = ("candidateCount", "requestCount", "attemptsUsed")


def _once(record: _Row, field: str, value: Any) -> None:
    """Set a fact that can never change after its first signed value."""
    if value is not None and record.setdefault(field, value) != value:
        raise _conflict()


def _attempt(
    row: _Row | None, after: AttemptState, operation: ChildOperation, agent: str
) -> _Row | None:
    """Move one outgoing attempt forward; a spent claim never becomes free."""
    identity = {
        "action_id": after.actionId,
        "goal_id": after.goalId,
        "operation_id": after.operationId,
        "provider_id": after.providerId,
        "request_id": after.requestId,
    }
    if row is None:
        if operation != "attempt_started":
            return None
        row = {
            **identity,
            "created_at": None,
            "history_delete_by": None,
            "record": {"state": after.state, "messageSha256": after.messageSha256},
        }
    record = row["record"]
    # Preparation adds the budget unit to the message, so only the digest of a
    # message that is still in preparation can change, and it changes once.
    fixed = (record["state"] == "preparing") == (after.state == "preparing")
    if any(row[field] != value for field, value in identity.items()) or (
        fixed and record["messageSha256"] != after.messageSha256
    ):
        raise _conflict()
    _once(record, "claimId", after.claimId)
    _once(record, "dispatchedAt", after.dispatchedAt)
    if after.claimId is not None:
        record["attemptCharged"] = True
    held, rank = _ATTEMPT_RANK[record["state"]], _ATTEMPT_RANK[after.state]
    if held == rank and record["state"] != after.state:
        raise _conflict()
    if rank < held:
        return row
    record.update(
        state=after.state,
        messageSha256=after.messageSha256,
        policyActivationId=after.policyActivationId,
        policyRevision=after.policyRevision,
    )
    if after.approvalId is not None:
        record["approvalId"] = after.approvalId
    if after.decision not in {None, "uncertain"} and after.decisionRevision is not None:
        decision: _Row = {
            "requestId": after.requestId,
            "requesterAgentId": agent,
            "providerAgentId": after.providerId,
            "revision": after.decisionRevision,
            "decision": after.decision,
        }
        if after.taskId is not None:
            decision["taskRef"] = {"agentId": after.providerId, "taskId": after.taskId}
        record["decision"] = decision
    return row


def _new_search(after: AttemptState, search: AttemptSearchFacts, agent: str) -> _Row:
    record: _Row = {
        "state": search.state,
        "actionId": after.actionId,
        **{field: getattr(search, field) for field in (*_COUNTERS, *_CLOCKS)},
    }
    if after.parentTaskId is not None:
        record["parentTaskRef"] = {"agentId": agent, "taskId": after.parentTaskId}
    return {
        "goal_id": after.goalId,
        "operation_id": after.operationId,
        "scope_id": after.scopeId,
        "artifact_id": None,
        "name": None,
        "record": record,
    }


def _search(
    row: _Row | None, after: AttemptState, operation: ChildOperation, agent: str
) -> _Row | None:
    """Keep the original clocks and the highest counters of one operation."""
    search = after.search
    if row is None:
        if operation != "attempt_started":
            return None
        row = _new_search(after, search, agent)
    record = row["record"]
    if row["scope_id"] != after.scopeId or any(
        record[clock] != getattr(search, clock) for clock in _CLOCKS
    ):
        raise _conflict()
    newer = search.requestCount > record["requestCount"]
    for field in _COUNTERS:
        # A refund is not repeated: a restored copy never gets an attempt back.
        record[field] = max(record[field], getattr(search, field))
    if record["actionId"] != after.actionId:
        if operation != "attempt_started" or not newer:
            return row
        record["actionId"] = after.actionId
    if record["state"] in _CLOSED_SEARCH:
        return row
    record["state"] = search.state
    if search.retryOf is not None:
        record["retryOf"] = search.retryOf
    if search.retryProviderId is not None:
        record["retryProvider"] = search.retryProviderId
    if after.taskId is not None and search.state == "accepted":
        record["taskRef"] = {"agentId": after.providerId, "taskId": after.taskId}
    return row


def _requester_claim(row: _Row | None, plan: RequesterActionChangePlan) -> _Row | None:
    """Spend the send claim from the action record when no child record has it."""
    if row is None:
        return None
    record = row["record"]
    if row["goal_id"] != plan.goalId or row["request_id"] != plan.requestId:
        raise _conflict()
    _once(record, "claimId", plan.claimId)
    _once(record, "dispatchedAt", plan.occurredAt)
    record["attemptCharged"] = True
    if _ATTEMPT_RANK[record["state"]] < _ATTEMPT_RANK["uncertain"]:
        record["state"] = "uncertain"
    return row


def _delegation(row: _Row | None, after: DelegationState) -> _Row | None:
    """Keep each stop request, and keep a child as uncertain when the facts disagree."""
    if row is None:
        return None
    if row["request_id"] != after.requestId or row["provider_id"] != after.providerId:
        raise _conflict()
    record = row["record"]
    prior = record.get("stopMessage")
    if after.stopKind != "none" and (
        prior is None or (prior["kind"], after.stopKind) == ("work.withdraw", "task.cancel")
    ):
        payload: _Row = {"requestId": after.requestId}
        if after.stopKind == "task.cancel":
            payload = {"taskRef": {"agentId": after.providerId, "taskId": after.childTaskId}}
        record["stopMessage"] = {
            "kind": after.stopKind,
            "messageId": after.stopMessageId,
            "payload": payload,
        }
    if after.childTaskId is not None:
        task = {"agentId": after.providerId, "taskId": after.childTaskId}
        _once(record, "childTaskRef", task)
    held, rank = record.get("childState"), _CHILD_RANK[after.childState]
    if rank == _CHILD_RANK[held] and held != after.childState:
        record["childState"] = "uncertain"
    elif rank > _CHILD_RANK[held]:
        record["childState"] = after.childState
    effect = after.childExternalEffectState
    if _EFFECT_RANK[effect] > _EFFECT_RANK[record.get("childExternalEffectState")]:
        record["childExternalEffectState"] = effect
    if after.rootReconciled:
        record["rootReconciled"] = True
    return row


def _binding(row: _Row | None, after: ParentBindingState) -> _Row | None:
    """Move the parent revision and keep its open child visible."""
    if row is None:
        return None
    record = row["record"]
    if record["acceptedTerms"].get("completeBy") not in (None, after.parentCompleteBy):
        raise _conflict()
    if after.parentRevision > record["revision"]:
        record["revision"] = after.parentRevision
        record["cancellation"]["childrenStopState"] = after.childrenStopState
    return row


def _cancellation(row: _Row | None, after: TaskCancellationState) -> _Row | None:
    """Keep a stop request; only a signed settlement can confirm the stop."""
    if row is None:
        return None
    if row["requester_id"] != after.requesterId or row["request_id"] != after.requestId:
        raise _conflict()
    record = row["record"]
    prior = record["cancellation"]
    if after.revision <= record["revision"]:
        # A stop request never goes away, and one revision has one core state.
        if (after.cancellationState != "none" and prior["state"] == "none") or (
            after.revision == record["revision"]
            and (record["lifecycle"], prior["state"]) != (after.lifecycle, after.cancellationState)
        ):
            raise _conflict()
        return row
    if record["lifecycle"] not in ("open", after.lifecycle):
        raise _conflict()
    record.update(lifecycle=after.lifecycle, revision=after.revision, updatedAt=after.updatedAt)
    record["cancellation"] = {
        "state": after.cancellationState,
        "updatedAt": after.cancellationUpdatedAt,
        "childrenStopState": after.childrenStopState,
        **({} if after.reason is None else {"reason": after.reason}),
    }
    record.pop("readyAt", None)
    if after.lifecycle == "open":
        record.update(progress="recovering", waitReasons=[])
    else:
        record.pop("progress", None)
        record.pop("waitReasons", None)
    return row


def _new_request(requester: str, request: str) -> _Row:
    return {
        "requester_id": requester,
        "request_id": request,
        "principal_id": None,
        "request_sha256": None,
        "message_sha256": None,
        "disclosure_receipt_id": None,
        "received_at": None,
        "accept_ends_at": None,
        "delete_by": None,
        "reserved": None,
        "approval_id": None,
        "task_id": None,
        "sender_trust": None,
        "terms": None,
        "decision": None,
    }


def _decide(row: _Row, decision: _Row) -> None:
    """Close a request once; its capacity reservation is not released here."""
    prior = row["decision"]
    if prior is not None and prior["revision"] >= decision["revision"]:
        if (
            prior["decision"] == "pending"
            or prior["revision"] == decision["revision"]
            and prior["decision"] != decision["decision"]
        ):
            raise _conflict()
        return
    if prior is not None and (
        prior["decision"] != "pending" or prior["revision"] + 1 != decision["revision"]
    ):
        raise _conflict()
    row["decision"] = decision


def _closed_request(row: _Row | None, after: ProviderDecisionState, agent: str) -> _Row:
    """Close one request; a request that came after the baseline stays closed too."""
    if row is None:
        row = _new_request(after.requesterId, after.requestId)
        row["message_sha256"] = after.messageSha256
    if row["message_sha256"] not in (None, after.messageSha256):
        raise _conflict()
    row["message_sha256"] = after.messageSha256
    decision: _Row = {
        "requestId": after.requestId,
        "requesterAgentId": after.requesterId,
        "providerAgentId": agent,
        "revision": after.revision,
        "updatedAt": after.decidedAt,
        "decision": after.decision,
        "decidedAt": after.decidedAt,
    }
    if after.declineCode is not None:
        decision["decline"] = {"code": after.declineCode}
    _decide(row, decision)
    return row


def _withdrawal(row: _Row | None, after: ProviderDecisionState) -> _Row:
    return row or {
        "requester_id": after.requesterId,
        "request_id": after.requestId,
        "withdrawn_at": after.decidedAt,
    }


def _terms(cap: TaskAcceptedCapsule | ApprovedTaskAcceptedCapsule) -> _Row:
    """Name the accepted work by its signed IDs, digests and last clock only."""
    terms: _Row = {
        "requestId": cap.requestId,
        "operationId": cap.operationId,
        "rootGoalRef": {"agentId": cap.rootGoalAgentId, "goalId": cap.rootGoalId},
        "completeBy": cap.completeBy,
        "requestUnitRef": {
            "authorityAgentId": cap.rootGoalAgentId,
            "goalId": cap.rootGoalId,
            "allocationId": cap.allocationId,
        },
        "requestSha256": cap.requestSha256,
        "inputMode": cap.inputMode,
        "inputRequired": cap.inputRequired,
    }
    if cap.parentTaskRef is not None:
        terms["parentTaskRef"] = cap.parentTaskRef.model_dump()
    return terms


def _accepted_request(
    row: _Row | None, cap: TaskAcceptedCapsule | ApprovedTaskAcceptedCapsule
) -> _Row:
    """Spend the request on its one task; it can never create another task."""
    if row is None:
        row = _new_request(cap.requesterAgentId, cap.requestId) | {
            "principal_id": cap.requesterPrincipalId,
            "request_sha256": cap.requestSha256,
            "received_at": cap.receivedAt,
            "accept_ends_at": cap.acceptEndsAt,
            "reserved": True,
            "terms": _terms(cap),
        }
    if row["request_sha256"] != cap.requestSha256 or row["task_id"] not in (
        None,
        cap.taskRef.taskId,
    ):
        raise _conflict()
    _decide(
        row,
        {
            "requestId": cap.requestId,
            "requesterAgentId": cap.requesterAgentId,
            "providerAgentId": cap.providerAgentId,
            "revision": cap.afterDecisionRevision,
            "updatedAt": cap.acceptedAt,
            "decision": "accepted",
            "decidedAt": cap.acceptedAt,
            "taskRef": cap.taskRef.model_dump(),
            "acceptedTerms": row["terms"] or _terms(cap),
        },
    )
    row["task_id"] = cap.taskRef.taskId
    row["terms"] = row["terms"] or _terms(cap)
    if isinstance(cap, ApprovedTaskAcceptedCapsule):
        row["approval_id"] = cap.approval.approvalId
    return row


def _accepted_task(
    row: _Row | None, cap: TaskAcceptedCapsule | ApprovedTaskAcceptedCapsule
) -> _Row:
    """Add the first revision of a task that never started."""
    if row is not None:
        if (row["requester_id"], row["request_id"]) != (cap.requesterAgentId, cap.requestId):
            raise _conflict()
        return row
    return {
        "task_id": cap.taskRef.taskId,
        "requester_id": cap.requesterAgentId,
        "request_id": cap.requestId,
        "input_received": None,
        "input_sha256": None,
        "input_delete_by": None,
        "input_collected_at": None,
        "record": {
            "taskRef": cap.taskRef.model_dump(),
            "requesterAgentId": cap.requesterAgentId,
            "revision": cap.initialTaskRevision,
            "updatedAt": cap.acceptedAt,
            "acceptedTerms": _terms(cap),
            "lifecycle": "open",
            "executionObservation": {
                "state": cap.initialExecutionState,
                "sourceAgentId": cap.providerAgentId,
                "observedAt": cap.acceptedAt,
            },
            "cancellation": {
                "state": "none",
                "updatedAt": cap.acceptedAt,
                "childrenStopState": "none",
            },
        },
    }


def _goal_work(row: _Row | None, after: GoalWorkState, agent: str) -> _Row:
    """Keep the newest root view and each stop message of one request."""
    if row is None:
        # The owner makes this row from the attempt and does not sign that step.
        row = {
            "action_id": after.actionId,
            "provider_revision": None,
            "provider_sha256": None,
            "record": {
                "goalRef": {"agentId": agent, "goalId": after.goalId},
                "requestId": after.requestId,
                "providerAgentId": after.providerId,
                "revision": -1,
            },
            "withdraw_message": None,
            "cancel_message": None,
        }
    record = row["record"]
    if (record["goalRef"]["goalId"], record["requestId"], record["providerAgentId"]) != (
        after.goalId,
        after.requestId,
        after.providerId,
    ):
        raise _conflict()
    for column, kind, message in (
        ("withdraw_message", "work.withdraw", after.withdrawMessageId),
        ("cancel_message", "task.cancel", after.cancelMessageId),
    ):
        if message is None:
            continue
        if row[column] is None:
            row[column] = {"kind": kind, "messageId": message}
        elif row[column]["messageId"] != message:
            raise _conflict()
    seen = row["provider_revision"]
    if after.providerRevision is not None and (seen is None or after.providerRevision >= seen):
        if seen == after.providerRevision and row["provider_sha256"] != after.providerSha256:
            raise _conflict()
        row.update(provider_revision=after.providerRevision, provider_sha256=after.providerSha256)
    if after.revision <= record["revision"]:
        return row
    record.update(
        revision=after.revision,
        requestState=after.requestState,
        withdrawalState=after.withdrawalState,
        cancellationState=after.cancellationState,
        availability=after.availability,
    )
    if after.taskId is not None:
        _once(record, "taskRef", {"agentId": after.providerId, "taskId": after.taskId})
    for field in ("taskLifecycle", "childrenStopState", "externalEffectState", "providerRevision"):
        if getattr(after, field) is not None:
            record[field] = getattr(after, field)
    # The progress and the result of the older view do not belong to this revision.
    for field in ("taskProgress", "resultRef", "updatedAt", "observedAt"):
        record.pop(field, None)
    return row


def _admitted(row: _Row | None, state: CapacityAccountingState) -> _Row:
    """Add a request from its signed queue place, and apply the hold of that place."""
    if state.decision is None or state.decisionRevision is None:
        raise _conflict()
    if row is None:
        row = _new_request(state.requesterId, state.requestId) | {
            "principal_id": state.principalId,
            "request_sha256": state.requestSha256,
            "received_at": state.receivedAt,
            "accept_ends_at": state.acceptEndsAt,
            "delete_by": state.deleteBy,
            "decision": {
                "requestId": state.requestId,
                "requesterAgentId": state.requesterId,
                "revision": state.decisionRevision,
                "decision": state.decision,
                **({} if state.decidedAt is None else {"decidedAt": state.decidedAt}),
            },
        }
    if row["request_sha256"] not in (None, state.requestSha256):
        raise _conflict()
    row["reserved"] = state.reserved
    return row


def _place(row: _Row | None, held: bool) -> _Row | None:
    """Move the queue place of a request with its job."""
    if row is not None:
        row["reserved"] = held
    return row


def _launched_task(row: _Row | None, cap: WorkerLaunchClaimedCapsule) -> _Row | None:
    """Use the complete signed task row of the launch, when it is the newer one."""
    if cap.controls is None:
        return row
    after = cap.controls.afterTask
    if row is None or row["record"]["revision"] < cap.afterTaskRevision:
        return copy.deepcopy(after)
    if row["request_id"] != after["request_id"] or row["requester_id"] != after["requester_id"]:
        raise _conflict()
    return row


def _close(record: _Row, lifecycle: str) -> None:
    record["lifecycle"] = lifecycle
    for field in ("progress", "waitReasons", "readyAt"):
        record.pop(field, None)


def _stopped_task(row: _Row | None, cap: StoppedCapsules) -> _Row | None:
    """Record that the worker stopped, with the same task result as the source rule."""
    if row is None:
        return None
    record = row["record"]
    if record["revision"] >= cap.afterTaskRevision:
        return row
    record.update(revision=cap.afterTaskRevision, updatedAt=cap.stopRecordedAt)
    record["executionObservation"] = {
        "state": cap.executionState,
        "sourceAgentId": cap.providerAgentId,
        "observedAt": cap.stopRecordedAt,
    }
    if record["lifecycle"] != "open":
        return row
    if isinstance(cap, WorkerStoppedCapsule) and record["cancellation"]["state"] == "none":
        _close(record, "completed" if cap.executionState == "completed" else "failed")
    else:
        record.update(progress="recovering", waitReasons=[])
        record.pop("readyAt", None)
    return row


def _channel_task(row: _Row | None, after: JobChannelState, agent: str) -> _Row | None:
    """Apply the task facts that a job change signed."""
    if row is None:
        return None
    record = row["record"]
    if record["revision"] >= after.taskRevision:
        return row
    if record["lifecycle"] not in ("open", after.taskLifecycle):
        raise _conflict()
    if record["cancellation"]["state"] != "none" and after.cancellationState == "none":
        raise _conflict()
    record["revision"] = after.taskRevision
    record["executionObservation"] = {
        "state": after.executionObservation,
        "sourceAgentId": agent,
    }
    record["cancellation"]["state"] = after.cancellationState
    if after.taskLifecycle != "open":
        _close(record, after.taskLifecycle)
    else:
        record.update(progress=after.taskProgress, waitReasons=[])
        record.pop("readyAt", None)
    return row


class ChildReplay(RowReplay):
    """Prepare the child-work rows before acquiring target SQL locks."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Apply each committed change to its row, in the order of the source."""
        super().__init__(_KEYS)
        authority = snapshot.journal.checkpoint.authorityRef
        order = intent_order(snapshot)
        for signed in snapshot.suffix:
            self.guard()
            capsule = signed.record.data
            if signed.record.phase != "commit" or authority.kind != "agent":
                continue
            position = order.get(str(signed.record.transactionId), signed.record.sequence)
            if isinstance(capsule, ActionChangeCapsule):
                plan = capsule.plan
                if isinstance(plan, RequesterActionChangePlan):
                    claim = partial(_requester_claim, plan=plan)
                    self.add("work_attempts", (plan.subjectId,), claim, order=position)
            elif isinstance(capsule, ACCEPTED_CAPSULE_TYPES):
                self._collect_accepted(position, capsule, authority.id)
            elif isinstance(capsule, ChildChangeCapsule):
                self._collect_child(position, capsule, authority.id)
            elif replays_session(capsule):
                self._collect_job(position, capsule, authority.id)
        self.deferred_count = self.run(snapshot)

    def _collect_accepted(
        self, order: int, cap: TaskAcceptedCapsule | ApprovedTaskAcceptedCapsule, agent: str
    ) -> None:
        if cap.providerAgentId != agent:
            raise _conflict()
        request = (cap.requesterAgentId, cap.requestId)
        self.add("work_requests", request, partial(_accepted_request, cap=cap), order=order)
        self.add(
            "work_tasks",
            (cap.taskRef.taskId,),
            partial(_accepted_task, cap=cap),
            order=order,
            revision=cap.initialTaskRevision,
        )

    def _collect_child(self, order: int, capsule: ChildChangeCapsule, agent: str) -> None:
        after, operation = capsule.after, capsule.plan.operation
        subject = (capsule.plan.subjectId,)
        add = partial(self.add, order=order)
        if isinstance(after, AttemptState):
            attempt = partial(_attempt, after=after, operation=operation, agent=agent)
            add("work_attempts", subject, attempt)
            # One change is counted once, also when it has two rows.
            search = partial(_search, after=after, operation=operation, agent=agent)
            add("work_searches", (after.goalId, after.operationId), search, counted=False)
        elif isinstance(after, DelegationState):
            add("work_attempts", subject, partial(_delegation, after=after))
        elif isinstance(after, ParentBindingState):
            binding = partial(_binding, after=after)
            add("work_tasks", subject, binding, revision=after.parentRevision)
        elif isinstance(after, TaskCancellationState):
            add(
                "work_tasks",
                subject,
                partial(_cancellation, after=after),
                revision=after.revision,
            )
        elif isinstance(after, GoalWorkState):
            add("goal_work", subject, partial(_goal_work, after=after, agent=agent))
        else:
            key = (after.requesterId, after.requestId)
            if after.withdrawalRecorded:
                add("work_withdrawals", key, partial(_withdrawal, after=after))
            before = capsule.plan.before
            if isinstance(before, ProviderDecisionState) and before.revision > 0:
                # Revision 0 is a withdrawal that came before its request.
                add("work_requests", key, partial(_closed_request, after=after, agent=agent))

    def _collect_job(self, order: int, capsule: object, agent: str) -> None:
        """Add the task and request side of a job change; the session replay counts it."""
        add = partial(self.add, order=order, counted=False)
        state = capacity_state(capsule)
        if state is not None:
            request = (state.requesterId, state.requestId)
            add("work_requests", request, partial(_admitted, state=state))
        elif isinstance(capsule, WorkerLaunchClaimedCapsule) and capsule.controls is not None:
            task = capsule.controls.afterTask
            launched = partial(_launched_task, cap=capsule)
            add("work_tasks", (task["task_id"],), launched, revision=capsule.afterTaskRevision)
            request = (task["requester_id"], task["request_id"])
            add("work_requests", request, partial(_place, held=False))
        elif isinstance(capsule, StoppedCapsules):
            stopped = partial(_stopped_task, cap=capsule)
            subject = (capsule.taskRef.taskId,)
            add("work_tasks", subject, stopped, revision=capsule.afterTaskRevision)
            if not isinstance(capsule, WorkerStoppedCapsule):
                request = (capsule.requesterAgentId, capsule.requestId)
                add("work_requests", request, partial(_place, held=capsule.returnPending))
        elif isinstance(capsule, SessionChangeCapsule) and isinstance(
            capsule.after, JobChannelState
        ):
            after = capsule.after
            channel = partial(_channel_task, after=after, agent=agent)
            add("work_tasks", (after.taskId,), channel, revision=after.taskRevision)
