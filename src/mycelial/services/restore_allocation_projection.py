"""Replay confirmed allocation controls without refunding cumulative request usage.

The baseline is an observed cut, not an empty ledger. Missing creation facts,
unclassified limit changes or an unjoinable goal revision block replacement;
falling back to the baseline could erase already projected confirmed charges.
Pending intents stay separate uncertain reservations; no absent terminal proves
rollback, unused allowance, stopped work or permission to dispatch.
"""

from __future__ import annotations

import copy
import time
from collections.abc import Callable, Iterator
from typing import Any

from mycelial.services.recovery_allocation_limit_types import AllocationLimitsState
from mycelial.services.recovery_goal_accounting_types import (
    GoalAccountingState,
    PlanAccountingState,
)
from mycelial.services.recovery_journal import (
    AccountingChangeCapsule,
    AllocationClaimClosedCapsule,
    AllocationClaimedCapsule,
    AllocationIssuedCapsule,
    AllocationObservedCapsule,
    AllocationTaskReconciledCapsule,
    RecoverableAllocationClaimedCapsule,
    RecoverableAllocationIssuedCapsule,
    SignedRecord,
)
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

ALLOCATION_DELTA_TYPES = (
    AllocationClaimedCapsule,
    AllocationClaimClosedCapsule,
    AllocationObservedCapsule,
    AllocationTaskReconciledCapsule,
)
ALLOCATION_CAPSULE_TYPES = (AllocationIssuedCapsule, *ALLOCATION_DELTA_TYPES)


class _Deferred(Exception):
    """A valid history requires more retained facts before replacement may proceed."""


def _conflict() -> ServiceFault:
    return ServiceFault("restore_projection_conflict", 409)


def allocation_subject(data: object) -> tuple[str, str] | None:
    """Return the goal and allocation named by a supported terminal fact."""
    if isinstance(data, ALLOCATION_CAPSULE_TYPES):
        return data.goalId, data.allocationId
    if isinstance(data, AccountingChangeCapsule) and isinstance(data.after, AllocationLimitsState):
        return data.after.goalId, data.after.allocationId
    return None


def goal_state(data: object) -> GoalAccountingState | None:
    """Return the complete goal budget and gate that a signed change left behind."""
    if isinstance(data, AccountingChangeCapsule):
        if isinstance(data.after, GoalAccountingState):
            return data.after
        if isinstance(data.after, PlanAccountingState):
            return data.after.goal
    return None


def _new_goal(state: GoalAccountingState, agent: str, owner: str) -> dict[str, Any]:
    """Keep only signed facts; the goal type, input, priority and checks stay absent."""
    record = {
        "goalRef": {"agentId": agent, "goalId": state.goalId},
        "ownerId": owner,
        "kind": state.goalKind,
        "revision": 0,
        "updatedAt": state.updatedAt,
        "lifecycle": state.lifecycle,
        "satisfaction": {"state": "unknown"},
        "workBudget": state.budget.model_dump(),
    }
    if state.deadline is not None:
        record["deadline"] = state.deadline
    return {
        "goal_id": state.goalId,
        "input_id": None,
        "scope_closed_at": None,
        "record": record,
        "inherited_limits": state.inheritedLimits.model_dump(),
    }


def _advance_goal(goal: dict[str, Any], state: GoalAccountingState) -> None:
    """Apply one signed goal state; an older one only confirms what is already spent."""
    record = goal["record"]
    budget = record["workBudget"]
    if record["kind"] != state.goalKind:
        raise _conflict()
    if state.goalRevision <= record["revision"]:
        if (
            state.budget.requestsUsed > budget["requestsUsed"]
            or state.budget.revisionsUsed > budget["revisionsUsed"]
            or (state.goalRevision == record["revision"] and state.lifecycle != record["lifecycle"])
        ):
            raise _conflict()
        return
    if (
        state.budget.requestsUsed < budget["requestsUsed"]
        or state.budget.revisionsUsed < budget["revisionsUsed"]
    ):
        raise _conflict()
    if record["satisfaction"]["state"] != state.satisfactionState:
        # The evidence of the earlier result does not belong to the new one.
        record["satisfaction"] = {"state": state.satisfactionState}
    record.update(
        revision=state.goalRevision,
        updatedAt=state.updatedAt,
        lifecycle=state.lifecycle,
        workBudget=state.budget.model_dump(),
    )
    goal["scope_closed_at"] = state.scopeClosedAt


def _initial(issue: RecoverableAllocationIssuedCapsule) -> dict[str, Any]:
    """Recreate the frozen source SQL first control record, excluding private limits metadata."""
    return {
        "allocation_id": issue.allocationId,
        "goal_id": issue.goalId,
        "requester_id": issue.requesterAgentId,
        "request_id": issue.requestId,
        "binding_sha256": issue.bindingSha256,
        "reservation_held": True,
        "continuation_open": False,
        "record": {
            "allocationId": issue.allocationId,
            "authorityAgentId": issue.replayFacts.binding["rootGoalRef"]["agentId"],
            "binding": copy.deepcopy(issue.replayFacts.binding),
            "revision": 1,
            "unitsCharged": 1,
            "state": "issued",
            "issuedAt": issue.issuedAt,
            "expiresAt": issue.expiresAt,
            "acceptanceObservation": {"state": "unknown"},
            "inheritedLimits": dict(issue.replayFacts.numericLimits),
            "depth": issue.depth,
        },
    }


def _allocation(
    history: list[SignedRecord],
    baseline: dict[str, Any] | None,
    intents: dict[str, int],
    cut: int,
    guard: Callable[[], None],
) -> dict[str, Any]:
    """Join one full-prefix first plan, exact source hashes and a baseline revision anchor."""
    first = history[0].record
    issue = first.data
    if not isinstance(issue, RecoverableAllocationIssuedCapsule):
        raise _Deferred()
    if baseline is None and intents.get(str(first.transactionId), 0) <= cut:
        # A delayed terminal is insufficient to resurrect an omitted older row.
        raise _Deferred()
    if baseline is not None and (
        not isinstance(baseline.get("record"), dict)
        or type(baseline["record"].get("revision")) is not int
    ):
        raise _Deferred()
    row = _initial(issue)
    source_hash = issue.allocationRecordSha256
    anchored = baseline is None

    def anchor() -> None:
        nonlocal anchored
        if baseline is not None and baseline["record"]["revision"] == row["record"]["revision"]:
            if baseline != row:
                raise _conflict()
            anchored = True

    anchor()
    for signed in history[1:]:
        guard()
        capsule = signed.record.data
        record = row["record"]
        if isinstance(capsule, AccountingChangeCapsule):
            before, after = capsule.plan.before, capsule.after
            if (
                not isinstance(before, AllocationLimitsState)
                or not isinstance(after, AllocationLimitsState)
                or before.goalId != issue.goalId
                or before.allocationId != issue.allocationId
                or before.bindingSha256 != issue.bindingSha256
                or before.minimumRequestsUsed != issue.afterRequestsUsed
                or record["state"] != "claimed"
                or record["revision"] != before.revision
                or source_hash != before.recordSha256
                or record["inheritedLimits"] != before.numericLimits
                or not row["reservation_held"]
                or (before.phase == "accepted") != row["continuation_open"]
            ):
                raise _conflict()
            record.update(revision=after.revision, inheritedLimits=dict(after.numericLimits))
            source_hash = after.recordSha256
            anchor()
            continue
        if not isinstance(capsule, ALLOCATION_DELTA_TYPES):
            raise _conflict()
        if (
            capsule.goalId != issue.goalId
            or capsule.bindingSha256 != issue.bindingSha256
            or capsule.beforeAllocationRevision != record["revision"]
            or capsule.beforeRecordSha256 != source_hash
            or capsule.minimumRequestsUsed != issue.afterRequestsUsed
        ):
            raise _conflict()
        if isinstance(capsule, AllocationClaimedCapsule):
            if isinstance(capsule, RecoverableAllocationClaimedCapsule):
                record["inheritedLimits"] = dict(capsule.numericLimits)
            elif capsule.inheritedLimitsSha256 != issue.inheritedLimitsSha256:
                # The original claim capsule has only the full-profile hash.
                # Changed numeric limits need their own retained typed facts.
                raise _Deferred()
            record.update(
                state="claimed",
                claimedAt=capsule.claimedAt,
                claimedByAgentId=capsule.claimedByAgentId,
            )
            row["reservation_held"] = capsule.reservationHeld
        elif isinstance(capsule, AllocationClaimClosedCapsule):
            record.update(claimClosedAt=capsule.closedAt, closeReason=capsule.reason)
            row.update(reservation_held=False, continuation_open=False)
        elif isinstance(capsule, AllocationObservedCapsule):
            record["acceptanceObservation"] = capsule.acceptanceObservation.model_dump(mode="json")
            row.update(
                reservation_held=capsule.reservationHeld, continuation_open=capsule.continuationOpen
            )
        else:
            if (row["reservation_held"], row["continuation_open"]) != (
                capsule.beforeReservationHeld,
                capsule.beforeContinuationOpen,
            ):
                raise _conflict()
            row.update(
                reservation_held=capsule.reservationHeld, continuation_open=capsule.continuationOpen
            )
        record["revision"] = capsule.afterAllocationRevision
        source_hash = capsule.afterRecordSha256
        anchor()
    if not anchored:
        # A newer observed baseline state may depend on an unterminated or
        # unsupported mutation. Preserve it instead of rewinding the record.
        raise _Deferred()
    return row


class AllocationReplay:
    """Prepare bounded coherent per-goal accounting replacements outside target SQL."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Join actual baseline rows to authenticated full-prefix allocation histories."""
        self._goals: dict[str, dict[str, Any]] = {}
        self._allocations: dict[str, dict[str, Any]] = {}
        self._new: set[str] = set()
        self._new_goals: set[str] = set()
        self.deferred_count = 0
        deadline = time.monotonic() + 300

        def guard() -> None:
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")

        affected: set[str] = set()
        # One entry for each change of a goal: revision, usage and the signed fact.
        changes: dict[
            str, list[tuple[int, int, AllocationIssuedCapsule | GoalAccountingState]]
        ] = {}
        submitted: dict[str, GoalAccountingState] = {}
        for signed in snapshot.suffix:
            guard()
            data = signed.record.data
            if signed.record.phase != "commit":
                continue
            subject, state = allocation_subject(data), goal_state(data)
            if state is not None and isinstance(data, AccountingChangeCapsule):
                affected.add(state.goalId)
                changes.setdefault(state.goalId, []).append(
                    (state.goalRevision, state.budget.requestsUsed, state)
                )
                if data.plan.before is None:
                    submitted[state.goalId] = state
                if data.plan.operation == "goal_renewal" or not isinstance(
                    data.after, GoalAccountingState
                ):
                    # The goal advances. Its plan or renewal row has private or
                    # missing facts, so that part of the change stays deferred.
                    self.deferred_count += 1
            elif subject is not None:
                affected.add(subject[0])
                if isinstance(data, AllocationIssuedCapsule):
                    changes.setdefault(data.goalId, []).append(
                        (data.afterGoalRevision, data.afterRequestsUsed, data)
                    )
        if not affected:
            return
        authority = snapshot.journal.checkpoint.authorityRef
        if authority.kind != "agent":
            raise _conflict()
        baseline = snapshot.baseline.baseline
        goals: dict[str, dict[str, Any]] = {}
        allocations: dict[str, dict[str, Any]] = {}
        instance: dict[str, Any] = {}
        for family, row in baseline.iter_records():
            guard()
            if family == "goals":
                goals[row["goal_id"]] = row
            elif family == "request_allocations":
                allocations[row["allocation_id"]] = row
            elif family == "instance":
                instance = row
        intents: dict[str, int] = {}
        histories: dict[str, list[SignedRecord]] = {}
        owners: dict[str, str] = {}
        active_allocations: set[str] = set()
        cut = baseline.manifest.headSequence
        for signed in snapshot.journal.records:
            guard()
            journal_record, data = signed.record, signed.record.data
            subject = allocation_subject(data)
            if journal_record.phase == "intent":
                intents[str(journal_record.transactionId)] = journal_record.sequence
            elif journal_record.phase == "commit" and subject is not None:
                goal_id, allocation_id = subject
                prior = owners.setdefault(allocation_id, goal_id)
                if prior != goal_id:
                    raise _conflict()
                if goal_id in affected:
                    histories.setdefault(allocation_id, []).append(signed)
                    if journal_record.sequence > cut:
                        active_allocations.add(allocation_id)
        by_goal: dict[str, list[str]] = {}
        for allocation in active_allocations:
            by_goal.setdefault(owners[allocation], []).append(allocation)
        for goal_id in sorted(affected):
            guard()
            try:
                history = changes.get(goal_id, [])
                if goal_id in goals:
                    goal = copy.deepcopy(goals[goal_id])
                elif goal_id in submitted and isinstance(instance.get("owner_id"), str):
                    goal = _new_goal(submitted[goal_id], authority.id, instance["owner_id"])
                    self._new_goals.add(goal_id)
                elif goal_id not in by_goal and not any(
                    isinstance(fact, AllocationIssuedCapsule) for _, _, fact in history
                ):
                    self.deferred_count += len(history)
                    continue
                else:
                    raise _Deferred()
                record = goal.get("record")
                if (
                    not isinstance(record, dict)
                    or not isinstance(record.get("workBudget"), dict)
                    or type(record["workBudget"].get("requestsUsed")) is not int
                    or type(record.get("revision")) is not int
                    or not isinstance(record.get("updatedAt"), str)
                    or not isinstance(record.get("goalRef"), dict)
                    or not isinstance(record.get("ownerId"), str)
                    or not isinstance(record.get("lifecycle"), str)
                ):
                    raise _Deferred()
                if goal["record"]["goalRef"] != {
                    "agentId": authority.id,
                    "goalId": goal_id,
                } or goal["record"]["ownerId"] != instance.get("owner_id"):
                    raise _conflict()
                spent: set[int] = set()
                for _, _, issue in sorted(history, key=lambda change: change[:2]):
                    guard()
                    if isinstance(issue, GoalAccountingState):
                        _advance_goal(goal, issue)
                        continue
                    if issue.afterRequestsUsed in spent:
                        raise _conflict()
                    spent.add(issue.afterRequestsUsed)
                    record, budget = goal["record"], goal["record"]["workBudget"]
                    if issue.afterRequestsUsed <= budget["requestsUsed"]:
                        if record["revision"] < issue.afterGoalRevision:
                            raise _conflict()
                        if (
                            isinstance(issue, RecoverableAllocationIssuedCapsule)
                            and record["revision"] == issue.afterGoalRevision
                            and record["updatedAt"] != issue.issuedAt
                        ):
                            raise _conflict()
                        continue
                    if (
                        not isinstance(issue, RecoverableAllocationIssuedCapsule)
                        or budget["requestsUsed"] != issue.beforeRequestsUsed
                        or record["revision"] != issue.beforeGoalRevision
                    ):
                        raise _Deferred()
                    if issue.replayFacts.binding["scope"] == "goal_plan" and (
                        record["lifecycle"] not in {"active", "blocked"}
                        or goal["scope_closed_at"] is not None
                    ):
                        raise _conflict()
                    if issue.replayFacts.binding["scope"] == "accepted_task" and record[
                        "lifecycle"
                    ] in {"failed", "cancelled", "expired"}:
                        raise _conflict()
                    budget["requestsUsed"] = issue.afterRequestsUsed
                    record.update(revision=issue.afterGoalRevision, updatedAt=issue.issuedAt)
                prepared: dict[str, dict[str, Any]] = {}
                for allocation in by_goal.get(goal_id, []):
                    guard()
                    creation = histories[allocation][0].record.data
                    if not isinstance(creation, RecoverableAllocationIssuedCapsule):
                        raise _Deferred()
                    if (
                        goal["record"]["workBudget"]["requestsUsed"] < creation.afterRequestsUsed
                        or goal["record"]["revision"] < creation.afterGoalRevision
                    ):
                        raise _conflict()
                    row = _allocation(
                        histories[allocation], allocations.get(allocation), intents, cut, guard
                    )
                    if row["record"]["authorityAgentId"] != authority.id or row["record"][
                        "binding"
                    ]["networkId"] != instance.get("network_id"):
                        raise _conflict()
                    prepared[allocation] = row
            except _Deferred:
                # Refuse the complete replacement before target SQL. Publishing
                # baseline fallbacks here could rewind a prior valid projection's
                # known usage and drop its held allocation/tombstone records.
                raise ServiceFault("restore_allocation_replay_incomplete", 409) from None
            self._goals[goal_id] = goal
            self._allocations.update(prepared)
            self._new.update(allocation for allocation in prepared if allocation not in allocations)

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Replace only fully joined known controls; usage never decreases."""
        if family == "goals":
            return self._goals.get(row["goal_id"], row)
        if family == "request_allocations":
            return self._allocations.get(row["allocation_id"], row)
        return row

    def additions(self) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield confirmed post-baseline creations, never proposed or uncertain records."""
        for goal in sorted(self._new_goals):
            yield "goals", self._goals[goal]
        for allocation in sorted(self._new):
            yield "request_allocations", self._allocations[allocation]
