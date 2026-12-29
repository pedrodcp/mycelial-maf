"""Replay plan attempts, spent steps, checks and renewals without the plan content.

A signed plan state has the identity and the clocks of an attempt, a step or a check.
It has only the digest of a step label, so a step that started after the baseline has
no label. Its operation identity shows that the work is spent. A replayed row permits
no work and does not prove that the earlier work stopped.
"""

from __future__ import annotations

import copy
import time
from collections.abc import Iterator
from datetime import datetime

from mycelial.services.recovery_goal_accounting_types import (
    GoalAccountingState,
    PlanAccountingState,
)
from mycelial.services.recovery_journal import AccountingChangeCapsule
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_row_replay import Row, intent_order, restore_conflict
from mycelial.services.settings import ServiceFault
from mycelial.services.work import digest

_KEYS = {
    "plan_runs": ("attempt_id",),
    "plan_steps": ("attempt_id", "operation_id"),
    "plan_checks": ("attempt_id", "invocation_id"),
    "goal_renewals": ("renewal_id",),
    "goal_renewal_policies": ("goal_id",),
}
# An attempt only moves forward. A closed attempt never opens again.
_ATTEMPT_ORDER = {"planning": 0, "active": 1, "superseded": 2, "obstacle": 2, "interrupted": 2}


def _clock(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _same(row: Row, facts: Row) -> None:
    """Refuse two different facts for one identity; clocks compare as times."""
    for name, value in facts.items():
        found = row[name]
        if name.endswith(("_at", "_by")) and found is not None and value is not None:
            found, value = _clock(found), _clock(value)
        if found != value:
            raise restore_conflict()


class PlanReplay:
    """Join each signed plan or renewal fact to the baseline rows, in source order."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Prepare the rows before any target SQL lock."""
        self.deferred_count = 0
        self._rows: dict[str, dict[tuple[str, ...], Row]] = {family: {} for family in _KEYS}
        self._new: set[tuple[str, tuple[str, ...]]] = set()
        self._deadline = time.monotonic() + 300
        changes: list[tuple[int, AccountingChangeCapsule]] = []
        goals: set[str] = set()
        intents = intent_order(snapshot)
        for signed in snapshot.suffix:
            self._guard()
            data = signed.record.data
            if signed.record.phase != "commit" or not isinstance(data, AccountingChangeCapsule):
                continue
            if data.plan.operation == "goal_submit":
                goals.add(data.plan.subjectId)
            elif isinstance(data.after, PlanAccountingState) or data.plan.operation in {
                "goal_renewal",
                "goal_renewal_policy",
            }:
                changes.append((intents[str(signed.record.transactionId)], data))
        if not changes:
            return
        baseline = snapshot.baseline.baseline
        self._cut = baseline.manifest.headSequence
        self._agent = snapshot.journal.checkpoint.authorityRef.id
        for family, row in baseline.iter_records():
            self._guard()
            if family == "goals":
                goals.add(row["goal_id"])
            elif family in _KEYS:
                self._rows[family][self._key(family, row)] = copy.deepcopy(row)
        for order, data in sorted(changes, key=lambda change: change[0]):
            self._guard()
            if data.plan.subjectId not in goals:
                continue  # The goal replay counts a change of an unknown goal.
            if isinstance(data.after, PlanAccountingState):
                complete = self._plan(data.after, order)
            elif isinstance(data.after, GoalAccountingState):
                complete = self._renewal(data, data.after, order)
            else:
                raise restore_conflict()
            self.deferred_count += not complete

    def _guard(self) -> None:
        if time.monotonic() >= self._deadline:
            raise ServiceFault("restore_projection_limit")

    @staticmethod
    def _key(family: str, row: Row) -> tuple[str, ...]:
        return tuple(row[column] for column in _KEYS[family])

    def _put(self, family: str, row: Row, order: int) -> Row | None:
        """Return the known row, or add a new one that the baseline could not contain."""
        key = self._key(family, row)
        found = self._rows[family].get(key)
        if found is not None:
            return found
        if order <= self._cut:
            # The baseline can omit an older row on purpose. Do not bring it back.
            return None
        self._rows[family][key] = row
        self._new.add((family, key))
        return row

    def _attempt(self, state: PlanAccountingState, order: int) -> Row | None:
        facts = {
            "goal_id": state.goal.goalId,
            "holder": state.holderId,
            "plan_id": state.planId,
            "revision": state.revision,
            "complete_by": state.completeBy,
            "evaluation_id": state.evaluationId,
            "created_at": state.createdAt,
        }
        row = self._put(
            "plan_runs",
            {
                "attempt_id": state.attemptId,
                "state": state.attemptState,
                "method_refs": None,
                "condition_inputs": None,
            }
            | facts,
            order,
        )
        if row is not None:
            _same(row, facts)
            if _ATTEMPT_ORDER[state.attemptState] > _ATTEMPT_ORDER[row["state"]]:
                row["state"] = state.attemptState
        return row

    def _plan(self, state: PlanAccountingState, order: int) -> bool:
        if self._attempt(state, order) is None:
            return False
        complete = True
        if state.predecessorAttemptId is not None:
            complete = self._retain(state, state.predecessorAttemptId, order)
        if state.step is not None:
            complete = self._step(state, order) and complete
        if state.check is not None:
            complete = self._check(state, order) and complete
        return complete

    def _retain(self, state: PlanAccountingState, predecessor: str, order: int) -> bool:
        """Close the earlier attempt and carry its spent work to the new one."""
        previous = self._rows["plan_runs"].get((predecessor,))
        complete = previous is not None
        if previous is not None:
            if previous["goal_id"] != state.goal.goalId:
                raise restore_conflict()
            if _ATTEMPT_ORDER[previous["state"]] < _ATTEMPT_ORDER["superseded"]:
                previous["state"] = "superseded"
        for family, identities in (
            ("plan_steps", state.retainedOperations),
            ("plan_checks", state.retainedCheckInvocations),
        ):
            for identity in identities:
                source = self._rows[family].get((predecessor, identity))
                if (state.attemptId, identity) in self._rows[family]:
                    continue
                if source is None:
                    complete = False
                    continue
                row = copy.deepcopy(source) | {"attempt_id": state.attemptId}
                complete = self._put(family, row, order) is not None and complete
        return complete

    def _step(self, state: PlanAccountingState, order: int) -> bool:
        step = state.step
        assert step is not None  # noqa: S101 -- the caller checks this.
        facts = {
            "started_at": step.startedAt,
            "accept_by": step.acceptBy,
            "input_due_by": step.inputDueBy,
            "complete_by": step.completeBy,
        }
        row = self._put(
            "plan_steps",
            {
                "attempt_id": state.attemptId,
                "step_id": None,
                "operation_id": step.operationId,
                "artifact_id": None,
                "released": step.released,
            }
            | facts,
            order,
        )
        if row is None:
            return False
        _same(row, facts)
        if row["step_id"] is not None and digest(row["step_id"]) != step.stepSha256:
            raise restore_conflict()
        if step.released:
            # The source releases the operation in each attempt that carries it.
            for (_, operation), carried in self._rows["plan_steps"].items():
                if operation == step.operationId:
                    carried["released"] = True
        return True

    def _check(self, state: PlanAccountingState, order: int) -> bool:
        check = state.check
        assert check is not None  # noqa: S101 -- the caller checks this.
        facts = {"input_sha256": check.inputSha256, "check_invocations": check.invocation_ids()}
        row = self._put(
            "plan_checks",
            {
                "attempt_id": state.attemptId,
                "step_id": None,
                "invocation_id": check.invocationId,
                "state": check.state,
            }
            | facts,
            order,
        )
        if row is None:
            return False
        _same(row, facts)
        if row["step_id"] is not None and digest(row["step_id"]) != check.stepSha256:
            raise restore_conflict()
        if check.state != "checking":
            for (_, invocation), carried in self._rows["plan_checks"].items():
                if invocation != check.invocationId:
                    continue
                if carried["state"] not in {"checking", check.state}:
                    raise restore_conflict()
                carried["state"] = check.state
        return True

    def _renewal(
        self, data: AccountingChangeCapsule, after: GoalAccountingState, order: int
    ) -> bool:
        renewal, before = after.renewal, data.plan.before
        if renewal is None or not isinstance(before, GoalAccountingState):
            raise restore_conflict()
        if data.plan.operation == "goal_renewal_policy":
            policy = {
                "goal_id": after.goalId,
                "activated_at": renewal.recordedAt,
                "interval_floor": renewal.intervalIndex,
                "policy_ref": {"sha256": renewal.policySha256},
            }
            row = self._put("goal_renewal_policies", policy, order)
            if row is None:
                return False
            if _clock(row["activated_at"]) < _clock(renewal.recordedAt):
                if row["policy_ref"]["sha256"] == renewal.policySha256:
                    policy["policy_ref"] = row["policy_ref"]
                row.update(policy)
            return True
        if renewal.renewalId is None:
            raise restore_conflict()
        facts = {
            "goal_id": after.goalId,
            "policy_digest": renewal.policySha256,
            "interval_index": renewal.intervalIndex,
        }
        record: Row = {
            "renewalId": renewal.renewalId,
            "goalRef": {"agentId": self._agent, "goalId": after.goalId},
            "policyRef": {"sha256": renewal.policySha256},
            "intervalIndex": renewal.intervalIndex,
            "renewedAt": renewal.recordedAt,
            "targetRequestRemaining": renewal.targetRequestRemaining,
            "targetRevisionRemaining": renewal.targetRevisionRemaining,
        }
        for suffix, budget in (("Before", before.budget), ("After", after.budget)):
            record["requests" + suffix] = {
                "ceiling": budget.requestLimit,
                "used": budget.requestsUsed,
            }
            record["revisions" + suffix] = {
                "ceiling": budget.revisionLimit,
                "used": budget.revisionsUsed,
            }
        row = self._put(
            "goal_renewals", {"renewal_id": renewal.renewalId, "record": record} | facts, order
        )
        if row is None:
            return False
        _same(row, facts)
        return True

    def project(self, family: str, row: Row) -> Row:
        """Return the replayed bookkeeping row; it permits no work."""
        if family not in _KEYS:
            return row
        return self._rows[family].get(self._key(family, row), row)

    def additions(self) -> Iterator[tuple[str, Row]]:
        """Yield the rows that started after the fenced baseline."""
        for family, key in sorted(self._new):
            yield family, self._rows[family][key]
