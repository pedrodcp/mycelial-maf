"""Confirm root outcomes with immutable approved checks and installed evidence.

Providers and HTTP callers cannot install evidence resolvers or mark a goal
satisfied. All worker execution occurs outside database transactions; owner
commands, deadlines, current evidence and original check identities are fenced
again before recording an outcome. Plan completion is never a satisfaction check.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import bounded_model
from mycelial.services.contracts import validate_record
from mycelial.services.decisions import DecisionStore
from mycelial.services.goals import (
    GOAL_RECORD_BYTES,
    TERMINAL_GOALS,
    goal_accounting_state,
    timestamp,
)
from mycelial.services.planning import PlanningStore
from mycelial.services.recovery_quota_accounting import bind_quota_owner
from mycelial.services.registered_bindings import registered_content
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, check_disk
from mycelial.services.work import digest

OUTCOME_BLOCKERS = frozenset(
    {
        "goal_evidence_missing",
        "goal_check_error",
        "goal_no_progress",
    }
)


@dataclass(frozen=True)
class GoalEvidence:
    """Supply minimised authorised facts through an installed, SQL-only adapter.

    The adapter must establish original-authority/retention permission, evidence
    identity, freshness and ordering. The bound is never inferred from peer text.
    Progress means an independent permitted planning path remains; execution still
    needs all normal policy, disclosure, budget and membership checks.
    """

    value: Any
    references: tuple[dict[str, Any], ...]
    valid_until: datetime
    progress_possible: bool


class GoalOutcomeStore:
    """Persist one check batch per evidence identity, including genuine rejection/errors."""

    def __init__(
        self,
        planner: PlanningStore,
        *,
        evidence: Callable[[Connection, UUID], GoalEvidence] | None = None,
    ) -> None:
        """Install explicit trusted adapters; no default production facts are assumed."""
        self.planner, self.goals, self.store = planner, planner.goals, planner.store
        self.policy, self.evidence, self.holder = planner.policy, evidence, uuid4()
        self.decisions = (
            DecisionStore(
                self.policy,
                planner.decisions.catalog,
                self.context_guard,
                launcher=planner.decisions.launcher,
            )
            if planner.decisions
            else None
        )

    def _facts(self, connection: Connection, goal: UUID) -> GoalEvidence:
        if self.evidence is None:
            raise ServiceFault("goal_evidence_missing", 409)
        facts = self.evidence(connection, goal)
        if (
            not isinstance(facts, GoalEvidence)
            or type(facts.progress_possible) is not bool
            or not isinstance(facts.valid_until, datetime)
            or facts.valid_until.tzinfo is None
            or facts.valid_until <= datetime.now(UTC)
            or len(facts.references) > 64
        ):
            raise ServiceFault("goal_evidence_missing", 409)
        references = tuple(bounded_model(ref) for ref in facts.references)
        for reference in references:
            validate_record("ArtifactRef", reference)
        if len({rfc8785.dumps(ref) for ref in references}) != len(references):
            raise ServiceFault("goal_evidence_missing", 409)
        value = bounded_model({"value": facts.value})["value"]
        # Empty static input carries no external data. Every nonempty factual
        # snapshot must be an exact registered value, not an adapter assertion.
        contents = tuple(registered_content(self.store, connection, ref) for ref in references)
        if not (type(value) is dict and not value and not contents) and not any(
            content.data == rfc8785.dumps(value) for content in contents
        ):
            raise ServiceFault("registered_goal_evidence_required", 403)
        until = min(
            [
                facts.valid_until,
                *(
                    RetentionLedger(self.store).bound(connection, content.artifact_id)
                    for content in contents
                ),
            ]
        )
        return GoalEvidence(value, references, until, facts.progress_possible)

    @staticmethod
    def _fingerprint(facts: GoalEvidence) -> str:
        # A later expiry alone cannot refresh rejected/expired evidence into a new check.
        return digest({"value": facts.value, "references": list(facts.references)})

    def _checks(self, connection: Connection, row: dict[str, Any]) -> list[dict[str, Any]]:
        record = row["record"]
        definition = self.policy.require_definition(
            connection, "goal_type", record["goalTypeRef"], pinned=True
        )
        checks = []
        for purpose, field in (
            ("satisfaction", "satisfactionCheckRefs"),
            ("failure", "terminalFailureCheckRefs"),
        ):
            if record.get(field, []) != definition.get(field, []):
                raise ServiceFault("goal_unavailable", 403)
            for ref in record.get(field, []):
                handler = self.policy.require_definition(
                    connection, "custom_handler", ref, pinned=True
                )
                if handler["role"] != "goal_check":
                    raise ServiceFault("goal_check_unavailable", 403)
                checks.append({"purpose": purpose, "reference": ref})
        if not 1 <= len(checks) <= 8:
            raise ServiceFault("goal_check_limit", 403)
        return checks

    def context_guard(self, connection: Connection, context: dict[str, Any]) -> None:
        """Fence read-only check jobs without requiring a suspended goal to resume pursuit."""
        self.goals.lock(connection)
        if context.get("kind") != "goal" or context["goalRef"]["agentId"] != str(self.goals.agent):
            raise ServiceFault("goal_check_unavailable", 403)
        goal = UUID(context["goalRef"]["goalId"])
        row = self.goals.load(connection, goal)
        self.goals.require_accounting(connection, goal)
        batch = (
            connection.execute(
                text(
                    "SELECT * FROM control.goal_check_runs WHERE goal_id=:goal "
                    "AND state='evaluating'"
                ),
                {"goal": goal},
            )
            .mappings()
            .one_or_none()
        )
        now = datetime.now(UTC)
        if (
            batch is None
            or batch["holder"] != self.holder
            or row["record"]["revision"] != batch["goal_revision"]
            or row["record"]["lifecycle"] in TERMINAL_GOALS
            or now >= min(batch["complete_by"], batch["valid_until"])
            or (
                "deadline" in row["record"]
                and now >= datetime.fromisoformat(row["record"]["deadline"])
            )
        ):
            raise ServiceFault("goal_check_unavailable", 403)
        if (
            self._checks(connection, row) != batch["checks"]
            or self._fingerprint(self._facts(connection, goal)) != batch["input_sha256"]
        ):
            raise ServiceFault("goal_evidence_changed", 409)

    def evaluate(
        self,
        identity: AuthenticatedIdentity,
        goal: UUID,
        *,
        evaluation: UUID | None = None,
    ) -> dict[str, Any]:
        """Recheck current facts; repeat events cannot rerun unchanged rejection until success."""
        identifier = evaluation or uuid4()
        if identifier.version != 4:
            raise ServiceFault("invalid_request", 400)
        self._publish_outcome_retry(identity, goal)
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, identity)
            row = self.goals.load(connection, goal)
            was_terminal = row["record"]["lifecycle"] in TERMINAL_GOALS
            self.goals.advance(connection, row)
            if row["record"]["lifecycle"] in TERMINAL_GOALS:
                if was_terminal:
                    self.goals.require_accounting(connection, goal)
                return self.goals._view(connection, row, advance=False)
            self.goals.require_accounting(connection, goal)
            try:
                facts = self._facts(connection, goal)
                checks = self._checks(connection, row)
                projected = bounded_model(row["record"])
                projected["satisfaction"] = dict(
                    state="unsatisfied",
                    checkRef=row["record"]["satisfactionCheckRefs"][0],
                    checkedAt=timestamp(datetime.now(UTC)),
                    evidenceRefs=list(facts.references),
                )
                if len(rfc8785.dumps(projected)) > GOAL_RECORD_BYTES - 512:
                    raise ServiceFault("goal_evidence_missing", 409)
            except ServiceFault:
                return self._apply(connection, row, None, [], [], "goal_evidence_missing")
            fingerprint = self._fingerprint(facts)
            running = (
                connection.execute(
                    text(
                        "SELECT * FROM control.goal_check_runs WHERE goal_id=:goal "
                        "AND state='evaluating'"
                    ),
                    {"goal": goal},
                )
                .mappings()
                .one_or_none()
            )
            if running:
                if datetime.now(UTC) < running["complete_by"]:
                    raise ServiceFault("goal_check_in_progress", 409)
                connection.execute(
                    text(
                        "UPDATE control.goal_check_runs SET state='interrupted' "
                        "WHERE evaluation_id=:id"
                    ),
                    {"id": running["evaluation_id"]},
                )
            prior = (
                connection.execute(
                    text(
                        "SELECT * FROM control.goal_check_runs WHERE goal_id=:goal AND "
                        "input_sha256=:sha AND checks=CAST(:checks AS jsonb) "
                        "ORDER BY created_at DESC,evaluation_id DESC LIMIT 1"
                    ),
                    {"goal": goal, "sha": fingerprint, "checks": rfc8785.dumps(checks).decode()},
                )
                .mappings()
                .one_or_none()
            )
            if prior:
                if prior["state"] != "complete" or datetime.now(UTC) >= prior["valid_until"]:
                    return self._apply(connection, row, None, checks, [], "goal_check_error")
                return self._apply(
                    connection,
                    row,
                    facts,
                    checks,
                    list(prior["outcomes"]),
                    checked_at=prior["checked_at"],
                )
            used = connection.execute(
                text("SELECT goal_id FROM control.goal_check_runs WHERE evaluation_id=:id"),
                {"id": identifier},
            ).scalar_one_or_none()
            if used is not None:
                if used != goal:
                    raise ServiceFault("invalid_request", 400)
                return self._apply(connection, row, None, checks, [], "goal_evidence_missing")
            check_disk(connection, dispatch=True)
            limits = self.policy.limits(connection, [row["inherited_limits"]])
            complete = min(
                facts.valid_until, datetime.now(UTC) + timedelta(seconds=limits["plannerSeconds"])
            )
            if "deadline" in row["record"]:
                complete = min(complete, datetime.fromisoformat(row["record"]["deadline"]))
            binding = digest([fingerprint, checks])
            bind_quota_owner(connection, uuid5(goal, f"goal-evaluation:{binding}"), binding)
            invocations = [str(uuid4()) for _ in checks]
            charge(
                connection,
                4096
                + len(rfc8785.dumps(checks))
                + len(rfc8785.dumps(invocations))
                + len(rfc8785.dumps(list(facts.references))),
                0,
            )
            connection.execute(
                text(
                    "INSERT INTO control.goal_check_runs("
                    "evaluation_id,goal_id,holder,goal_revision,"
                    "input_sha256,checks,invocations,evidence_refs,complete_by,valid_until,state) "
                    "VALUES (:id,:goal,:holder,:revision,:sha,CAST(:checks AS jsonb),"
                    "CAST(:jobs AS jsonb),CAST(:refs AS jsonb),:deadline,:valid,'evaluating')"
                ),
                dict(
                    id=identifier,
                    goal=goal,
                    holder=self.holder,
                    revision=row["record"]["revision"],
                    sha=fingerprint,
                    checks=rfc8785.dumps(checks).decode(),
                    jobs=rfc8785.dumps(invocations).decode(),
                    refs=rfc8785.dumps(list(facts.references)).decode(),
                    deadline=complete,
                    valid=facts.valid_until,
                ),
            )
            revision = row["record"]["revision"]
            context = {"kind": "goal", "goalRef": row["record"]["goalRef"]}
        outcomes = []
        for invocation, check in zip(invocations, checks, strict=True):
            outcome = "error"
            try:
                if self.decisions is not None:
                    result = self.decisions.execute(
                        UUID(invocation), check["reference"], context, facts.value, complete
                    )
                    if result.state == "valid" and result.output:
                        outcome = result.output["outcome"]
            except ServiceFault:
                pass
            outcomes.append(outcome)
        with self.store.pools.ordinary.begin() as connection:
            self.planner._manage(connection, identity)
            row = self.goals.load(connection, goal)
            self.goals.advance(connection, row)
            current = False
            try:
                refreshed = self._facts(connection, goal)
                current = (
                    row["record"]["revision"] == revision
                    and datetime.now(UTC) < complete
                    and self._fingerprint(refreshed) == fingerprint
                    and self._checks(connection, row) == checks
                )
            except ServiceFault:
                refreshed = facts
            checked = datetime.now(UTC)
            connection.execute(
                text(
                    "UPDATE control.goal_check_runs SET state=:state,"
                    "outcomes=CAST(:outcomes AS jsonb),checked_at=:checked "
                    "WHERE evaluation_id=:id AND holder=:holder AND state='evaluating'"
                ),
                dict(
                    id=identifier,
                    holder=self.holder,
                    state="complete" if current else "interrupted",
                    outcomes=rfc8785.dumps(outcomes if current else []).decode(),
                    checked=checked if current else None,
                ),
            )
            if (
                row["record"]["lifecycle"] in TERMINAL_GOALS
                or row["record"]["revision"] != revision
            ):
                return self.goals._view(connection, row)
            return self._apply(
                connection,
                row,
                refreshed if current else None,
                checks,
                outcomes if current else [],
                "goal_check_error" if not current else None,
                checked_at=checked,
            )

    def _publish_outcome_retry(self, identity: AuthenticatedIdentity, goal: UUID) -> None:
        """Recover only a locally committed goal outcome before another evaluation."""
        capture = self.goals.accounting
        with self.store.pools.control.begin() as connection:
            if not capture.active(connection):
                return
            self.planner._manage(connection, identity)
            pending = tuple(
                connection.execute(
                    text("""
                SELECT change_id FROM control.recovery_accounting_changes
                WHERE family='goals' AND subject=:goal AND terminal_receipt IS NULL
                AND capsule->'plan'->>'operation'='goal_outcome'
                ORDER BY ordinal LIMIT 16
            """),
                    {"goal": goal},
                ).scalars()
            )
        for key in pending:
            capture.publish(key)

    def _apply(
        self,
        connection: Connection,
        row: dict[str, Any],
        facts: GoalEvidence | None,
        checks: list[dict[str, Any]],
        outcomes: list[str],
        error: str | None = None,
        *,
        checked_at: datetime | None = None,
    ) -> dict[str, Any]:
        record = row["record"]
        original = bounded_model(record)
        before = rfc8785.dumps(record)
        capture = self.goals.accounting
        initial = goal_accounting_state(row) if capture.active(connection) else None
        satisfaction = [
            value
            for check, value in zip(checks, outcomes, strict=False)
            if check["purpose"] == "satisfaction"
        ]
        failure = any(
            value == "matched"
            for check, value in zip(checks, outcomes, strict=False)
            if check["purpose"] == "failure"
        )
        satisfied = bool(satisfaction) and all(value == "matched" for value in satisfaction)
        if "error" in outcomes or len(outcomes) != len(checks) or facts is None:
            error = error or "goal_check_error"
        state = "unknown" if error else "satisfied" if satisfied else "unsatisfied"
        record["satisfaction"] = {"state": state}
        if facts is not None and checks:
            record["satisfaction"].update(
                checkRef=record["satisfactionCheckRefs"][0],
                checkedAt=timestamp(checked_at or datetime.now(UTC)),
                evidenceRefs=list(facts.references),
            )
        blockers = [
            reason for reason in record.get("blockers", []) if reason not in OUTCOME_BLOCKERS
        ]
        if error:
            blockers.append(error)
        elif not satisfied and facts is not None and not facts.progress_possible:
            blockers.append("goal_no_progress")
        record["blockers"] = sorted(set(blockers))
        lifecycle = record["lifecycle"]
        if failure:
            record.update(lifecycle="failed", outcomeReason="terminal_failure_criteria")
        elif satisfied and not error and record["kind"] == "finite":
            record["lifecycle"] = "achieved"
        elif lifecycle != "suspended":
            record["lifecycle"] = (
                "blocked"
                if any(reason not in OUTCOME_BLOCKERS for reason in blockers)
                or (blockers and not (facts and facts.progress_possible))
                else "active"
            )
        closes_scope = record["lifecycle"] in {"achieved", "failed"}
        if closes_scope:
            record["blockers"] = []
        if rfc8785.dumps(record) != before:
            goal = row["goal_id"]
            key = uuid5(goal, f"goal_outcome:{record['revision']}")
            prepared = capture.prepare(
                connection,
                "goal_outcome",
                goal,
                key,
                initial,
                mandatory=closes_scope,
                request_sha256=digest(record),
            )
            record.update(revision=record["revision"] + 1, updatedAt=timestamp(datetime.now(UTC)))
            if closes_scope:
                self._close_scope(connection, row)
            if self.goals.save(connection, row, unexpired=closes_scope):
                if prepared is not None:
                    capture.save(connection, prepared, goal_accounting_state(row))
                    capture.publish_after_commit(connection, key)
            else:
                # Only the existing expiry path may close a goal after its deadline.
                row["record"] = original
                self.goals.advance(connection, row)
        return self.goals._view(connection, row)

    def _close_scope(self, connection: Connection, row: dict[str, Any]) -> None:
        record = row["record"]
        if record["lifecycle"] in {"achieved", "failed"}:
            closed_at = datetime.now(UTC)
            if "deadline" in record:
                closed_at = min(closed_at, datetime.fromisoformat(record["deadline"]))
            self.goals.close_unanswered(
                connection,
                row["goal_id"],
                root_only=record["lifecycle"] == "achieved",
                closed_at=closed_at,
            )
            connection.execute(
                text(
                    "UPDATE control.goals SET scope_closed_at=coalesce(scope_closed_at,:now) "
                    "WHERE goal_id=:goal"
                ),
                {"goal": row["goal_id"], "now": closed_at},
            )
            row["scope_closed_at"] = row.get("scope_closed_at") or closed_at
