"""Coordinate one durable bounded plan and dispatch through existing work authorities.

This is an installed compatibility consumer. HTTP callers can inspect a plan but
cannot supply trusted evidence, planner code, input resolvers or work sessions.
Durable event reassessment is installed through GoalController; goal outcomes
remain a separate controller responsibility.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import count
from threading import Lock
from typing import Any
from uuid import UUID, uuid4, uuid5

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.launcher_http import LauncherClient
from mycelial.planning import ExpandedPlan, HierarchicalPlanner, bind_inputs, validate_graph
from mycelial.policy import bounded_model
from mycelial.schema_validation import validate_instance
from mycelial.services.contracts import validate_record
from mycelial.services.decisions import DecisionStore, decision_invocation_id
from mycelial.services.goals import TERMINAL_GOALS, GoalStore, goal_accounting_state, timestamp
from mycelial.services.known_values import validate_stored
from mycelial.services.locked_reads import (
    expect_reads,
    read_locked,
    read_locked_row,
    read_locked_value,
)
from mycelial.services.origins import OriginStore
from mycelial.services.recovery_accounting_changes import AggregateProof, AuthenticatedRelay
from mycelial.services.recovery_first_bound import record_id
from mycelial.services.recovery_goal_accounting_types import (
    PlanAccountingState,
    PlanCheckAccountingFacts,
    PlanStepAccountingFacts,
)
from mycelial.services.recovery_quota_accounting import (
    bind_quota_owner,
    publish_storage_quota,
    quota_change_id,
)
from mycelial.services.recovery_records import (
    RecordAdmission,
    complete_record,
    prepare_records,
    publish_records,
    require_record,
)
from mycelial.services.registered_bindings import (
    bind_journal,
    registered_content,
    require_journal,
    snapshot_reference,
)
from mycelial.services.requester import WorkRequester, WorkSearchScope
from mycelial.services.retention_ledger import RetentionLedger
from mycelial.services.settings import ServiceFault
from mycelial.services.store import charge, check_disk
from mycelial.services.wire import decode_body, decode_value
from mycelial.services.work import digest
from mycelial.services.worker_catalog import WorkerCatalog

_RELEASED_STEP_SELECTION = """
    SELECT c.*,s.attempt_id,s.step_id,s.operation_id,s.started_at,s.accept_by,
        s.input_due_by,s.complete_by,s.released,r.goal_id AS source_goal,
        EXISTS(SELECT 1 FROM control.recovery_accounting_gaps g
               WHERE g.family='goals' AND g.subject=c.subject
               AND g.first_change_id=c.change_id) AS exact_gap
    FROM control.recovery_accounting_changes c
    LEFT JOIN control.plan_steps s
        ON s.attempt_id=(c.capsule->'after'->>'attemptId')::uuid
        AND s.operation_id=(c.capsule->'after'->'step'->>'operationId')::uuid
    LEFT JOIN control.plan_runs r ON r.attempt_id=s.attempt_id
    WHERE c.family='goals'
    AND (c.capsule->'plan'->>'operation' IN ('plan_step_abandon','plan_step_release')
        OR (c.capsule->'plan'->>'operation'='plan_step_prepare' AND s.released))
    ORDER BY c.ordinal LIMIT :limit
"""

_PLANNING_RETRYABLE = {
    "busy",
    "journal_capacity_exceeded",
    "journal_capture_pending",
    "journal_unavailable",
    "rate_limited",
    "storage_pressure",
    "storage_unavailable",
}

_CONDITION_PENDING = _PLANNING_RETRYABLE | {"condition_evidence_changed", "job_already_dispatched"}


@dataclass
class _PlanningSelection:
    """Keep an attempt's method and input digests only in its live holder."""

    principal: UUID
    evaluation: UUID | None
    revise: bool
    complete_by: datetime
    method: dict[str, str]
    claim_until: datetime | None = None
    candidate: dict[str, Any] | None = None
    conditions: dict[UUID, str] = field(default_factory=dict)
    retryable: bool = False

    @property
    def attempt(self) -> UUID | None:
        return self.candidate["attempt_id"] if self.candidate is not None else None


@dataclass(frozen=True)
class PlanStepSession:
    """Name one durable operation at the installed requester boundary; never decoded from JSON."""

    attempt_id: UUID
    step_id: str


@dataclass(frozen=True)
class StepEvidence:
    """Requester-trusted retained output, bound to an actual accepted task.

    Installed adapters must establish retention/input permission and requester check
    identities. Provider completion alone cannot set either validation field.
    Unknown stopping/external effects retain the occupied step reservation.
    """

    task_ref: dict[str, str]
    execution_completed: bool
    schema_passed: bool
    application_passed: bool
    settled: bool
    output: Any
    output_ref: dict[str, Any] | None = None


def _plan_accounting_state(
    run: dict[str, Any],
    row: dict[str, Any],
    step: PlanStepAccountingFacts | None = None,
    *,
    predecessor: UUID | None = None,
    retained_operations: list[str] | None = None,
    retained_check_invocations: list[str] | None = None,
) -> PlanAccountingState:
    return PlanAccountingState.model_validate(
        {
            "goal": goal_accounting_state(row),
            "attemptId": str(run["attempt_id"]),
            "planId": str(run["plan_id"]),
            "holderId": str(run["holder"]),
            "attemptState": run["state"],
            "revision": run["revision"],
            "createdAt": timestamp(run["created_at"]),
            "completeBy": timestamp(run["complete_by"]),
            "evaluationId": str(run["evaluation_id"]) if run.get("evaluation_id") else None,
            "step": step,
            "predecessorAttemptId": str(predecessor) if predecessor else None,
            "retainedOperations": retained_operations or [],
            "retainedCheckInvocations": retained_check_invocations or [],
        }
    )


def _step_accounting_facts(
    identifier: str, row: dict[str, Any], *, released: bool
) -> PlanStepAccountingFacts:
    return PlanStepAccountingFacts(
        stepSha256=digest(identifier),
        operationId=str(row["operation_id"]),
        startedAt=timestamp(row["started_at"]),
        acceptBy=timestamp(row["accept_by"]),
        inputDueBy=timestamp(row["input_due_by"]),
        completeBy=timestamp(row["complete_by"]),
        released=released,
    )


def _first_step_reservation(
    step: PlanStepAccountingFacts,
    identifier: str,
    limits: dict[str, Any],
    row: dict[str, Any],
) -> dict[str, Any]:
    """Reuse the first held slot and refuse fresh work after its original bounds."""
    started = datetime.fromisoformat(step.startedAt)
    accepted_by = datetime.fromisoformat(step.acceptBy)
    input_due = datetime.fromisoformat(step.inputDueBy)
    complete = datetime.fromisoformat(step.completeBy)
    deadline = row["record"].get("deadline")
    if step.released or step.stepSha256 != digest(identifier):
        raise ServiceFault("journal_capture_pending")
    if datetime.now(UTC) >= accepted_by:
        raise ServiceFault("plan_step_closed", 409)
    if (
        complete > started + timedelta(seconds=limits["completionSeconds"])
        or accepted_by > started + timedelta(seconds=limits["acceptanceSeconds"])
        or input_due > started + timedelta(seconds=limits["inputDeliverySeconds"])
        or (deadline is not None and complete > datetime.fromisoformat(deadline))
    ):
        raise ServiceFault("planning_authority_unavailable", 403)
    return dict(
        operation_id=UUID(step.operationId),
        started_at=started,
        accept_by=accepted_by,
        input_due_by=input_due,
        complete_by=complete,
    )


def _begin_key(goal: UUID, revision: int, evaluation: UUID | None) -> UUID:
    return uuid5(goal, f"plan_begin:{revision}:{evaluation}")


class PlanningStore:
    """Serialize attempts/activation and fence every WorkRequester dispatch recheck."""

    def __init__(
        self,
        goals: GoalStore,
        *,
        catalog: WorkerCatalog | None = None,
        launcher: LauncherClient | None = None,
        resolve_input: Callable[[Connection, dict[str, str]], Any] | None = None,
        evidence: Callable[[Connection, UUID, str], StepEvidence | None] | None = None,
        condition_input: Callable[[Connection, UUID, dict[str, str]], Any] | None = None,
        peer_identity: AuthenticatedIdentity | None = None,
        enabled: bool = True,
        strategy: Callable[[list[dict[str, str]]], list[dict[str, str]]] | None = None,
        retain_plan: Callable[[bytes, tuple[dict[str, Any], ...], datetime], dict[str, Any]]
        | None = None,
    ) -> None:
        """Install trusted adapters explicitly; disable or replace default method ordering.

        A replacement may reorder approved alternatives, never introduce a method,
        executable step or authority outside that immutable approved catalogue.
        """
        self.goals, self.store, self.policy = goals, goals.store, goals.policy
        self.holder = uuid4()
        self._planning_lock = Lock()
        self._planning_now: set[UUID] = set()
        self._planning_selections: dict[UUID, _PlanningSelection] = {}
        self.resolve_input, self.evidence, self.peer_identity = (
            resolve_input,
            evidence,
            peer_identity,
        )
        self.enabled, self.strategy, self.retain_plan = enabled, strategy, retain_plan
        self.condition_input = condition_input
        self.decisions = (
            DecisionStore(self.policy, catalog, self.condition_guard, launcher=launcher)
            if catalog
            else None
        )

    def _manage(self, connection: Connection, identity: AuthenticatedIdentity) -> None:
        """Keep installed planning mutations behind the owner's goal-management role."""
        self.goals._owner(connection, identity)
        self.store.authorize(
            connection, identity.principal_id, "owner:goal:manage", identity.receiver_id
        )

    def _goal(
        self, connection: Connection, goal: UUID, *, check_accounting: bool = True
    ) -> dict[str, Any]:
        row = self.goals.load(connection, goal)
        self.goals.advance(connection, row)
        if row["record"]["lifecycle"] not in {"active", "blocked"}:
            raise ServiceFault("goal_stopped", 403)
        if check_accounting:
            self.goals.require_accounting(connection, goal)
        self.policy.require_definition(
            connection, "goal_type", row["record"]["goalTypeRef"], pinned=True
        )
        if row["record"]["kind"] == "standing":
            self.goals.require_standing_work(connection, row)
        return row

    @staticmethod
    def _run(connection: Connection, goal: UUID, state: str) -> dict[str, Any] | None:
        row = read_locked_row(
            connection,
            "SELECT * FROM control.plan_runs WHERE goal_id=:goal AND state=:state",
            {"goal": goal, "state": state},
        )
        return dict(row) if row else None

    def _input_content(
        self, connection: Connection, row: dict[str, Any]
    ) -> tuple[Any, tuple[dict[str, Any], ...]]:
        if row["input_id"] is None:
            return {}, ()
        ref = read_locked_value(
            connection,
            "SELECT input_ref FROM payload.goal_inputs WHERE input_id=:id",
            {"id": row["input_id"]},
        )
        if ref is None:
            raise ServiceFault("input_evidence_missing", 409)
        declared = snapshot_reference(ref)
        if UUID(declared["ownerAgentId"]) != UUID(self.store.settings.instance_id):
            # A remote pointer needs a separately authenticated copy/ingestion
            # seam; a resolver cannot invent a local alias for another owner.
            raise ServiceFault("registered_content_required", 403)
        original = OriginStore(self.store).load(connection, UUID(declared["artifactId"]))
        reference = dict(
            ownerAgentId=self.store.settings.instance_id,
            artifactId=str(original.artifact_id),
            sha256=original.origin_ref["sha256"],
        )
        if "sha256" in declared and declared["sha256"] != reference["sha256"]:
            raise ServiceFault("input_evidence_changed", 409)
        if self.resolve_input is not None:
            resolved = snapshot_reference(self.resolve_input(connection, dict(reference)))
            if (
                UUID(resolved["ownerAgentId"]) != UUID(reference["ownerAgentId"])
                or UUID(resolved["artifactId"]) != original.artifact_id
                or resolved.get("sha256", reference["sha256"]) != reference["sha256"]
            ):
                raise ServiceFault("input_evidence_changed", 409)
        # Recheck after the installed callback. It may materialise the same
        # immutable identity, never replace a declared input or change its bytes.
        content = registered_content(self.store, connection, reference)
        return bounded_model({"input": decode_value(content.data)})["input"], (reference,)

    def _input(self, connection: Connection, row: dict[str, Any]) -> Any:
        return self._input_content(connection, row)[0]

    def _condition_content(
        self, connection: Connection, goal: UUID, check: dict[str, str]
    ) -> tuple[Any, tuple[dict[str, Any], ...]]:
        if self.condition_input is None:
            return {}, ()
        reference = snapshot_reference(self.condition_input(connection, goal, check))
        content = registered_content(self.store, connection, reference)
        return bounded_model({"input": decode_value(content.data)})["input"], (reference,)

    def _retain_plan_content(
        self,
        identity: AuthenticatedIdentity,
        encoded: bytes,
        references: tuple[dict[str, Any], ...],
        until: datetime,
        classification: str,
        identifier: UUID,
    ) -> dict[str, Any]:
        # This owner-authorised ingestion is outside the planning lock. It cannot
        # borrow the goal role to bypass owner:artifact:manage, and activation
        # repeats all authority/source checks after it returns.
        if self.retain_plan is not None:
            try:
                return snapshot_reference(self.retain_plan(encoded, references, until))
            except Exception:
                # Installed callback failures may contain private values; never
                # copy their exception text into owner state or ordinary logs.
                raise ServiceFault("registered_plan_unavailable") from None
        origins = OriginStore(self.store)
        if references:
            content = origins.register_derived(
                identity,
                identifier,
                encoded,
                sources=tuple(UUID(ref["artifactId"]) for ref in references),
                classification=classification,
                delete_by=until,
                allow_minimal_control=True,
            )
        else:
            content = origins.register_original(
                identity,
                identifier,
                encoded,
                classification=classification,
                delete_by=until,
                allow_minimal_control=True,
            )
        return dict(
            ownerAgentId=self.store.settings.instance_id,
            artifactId=str(content.artifact_id),
            sha256=content.origin_ref["sha256"],
        )

    def _types(
        self, connection: Connection, references: list[dict[str, str]], *, pinned: bool
    ) -> None:
        for ref in references:
            body = self.policy.require_definition(connection, "goal_type", ref, pinned=pinned)
            checks = body["satisfactionCheckRefs"] + body.get("terminalFailureCheckRefs", [])
            if len(checks) > 8:
                raise ServiceFault("goal_check_limit", 403)
            for check in checks:
                handler = self.policy.require_definition(
                    connection, "custom_handler", check, pinned=pinned
                )
                if handler["role"] != "goal_check":
                    raise ServiceFault("goal_check_unavailable", 403)

    def _methods(self, connection: Connection) -> list[dict[str, Any]]:
        refs = list(
            connection.execute(
                text(
                    "SELECT a.record->'definitionRef' FROM control.activation_slots s JOIN "
                    "control.definition_activations a USING(activation_id) "
                    "WHERE a.record->>'kind'='planning_method' AND a.record->>'state'='active' "
                    "ORDER BY s.slot LIMIT 65"
                )
            ).scalars()
        )
        if len(refs) > 64:
            raise ServiceFault("planning_catalog_limit", 409)
        return [self.policy.require_definition(connection, "planning_method", ref) for ref in refs]

    def _approved(self, connection: Connection, run: dict[str, Any], graph: ExpandedPlan) -> None:
        row = self._goal(connection, run["goal_id"])
        refs = [row["record"]["goalTypeRef"]]
        refs.extend(step["goalTypeRef"] for step in graph.steps if step["kind"] == "subgoal")
        self._types(connection, refs, pinned=run["state"] == "active")
        for ref in graph.method_refs:
            body = self.policy.require_definition(
                connection, "planning_method", ref, pinned=run["state"] == "active"
            )
            for check in body["conditionRefs"]:
                handler = self.policy.require_definition(
                    connection, "custom_handler", check, pinned=run["state"] == "active"
                )
                if handler["role"] != "planning_condition":
                    raise ServiceFault("condition_unavailable", 403)
                supplied, references = self._condition_content(connection, run["goal_id"], check)
                if run.get("condition_inputs", {}).get(check["sha256"]) != digest(
                    {"value": supplied, "references": list(references)}
                ):
                    raise ServiceFault("condition_evidence_changed", 403)
        if run["state"] == "active":
            require_journal(self.store, connection, "plan_body", run["attempt_id"])
            stored = read_locked_value(
                connection,
                "SELECT body FROM payload.plan_bodies WHERE attempt_id=:id",
                {"id": run["attempt_id"]},
            )
            _, references = self._input_content(connection, row)
            if stored is None or stored.get("inputRefs") != list(references):
                raise ServiceFault("input_evidence_changed", 409)
        limits = self.policy.limits(connection, [row["inherited_limits"]])
        if len(graph.steps) > limits["expandedPlanSteps"]:
            raise ServiceFault("plan_step_limit", 403)
        for identifier in graph.parents:
            depth, parent = 1, identifier
            while parent in graph.parents:
                depth += 1
                parent = graph.parents[parent]
                if depth > min(8, limits["methodDepth"]):
                    raise ServiceFault("method_depth", 403)

    def _body(
        self, connection: Connection, run: dict[str, Any]
    ) -> tuple[dict[str, Any], ExpandedPlan]:
        require_record(self.store, connection, "plan_body", str(run["attempt_id"]))
        identifiers = require_journal(self.store, connection, "plan_body", run["attempt_id"])
        stored = read_locked_value(
            connection,
            "SELECT body FROM payload.plan_bodies WHERE attempt_id=:id",
            {"id": run["attempt_id"]},
        )
        if stored is None:
            raise ServiceFault("plan_unavailable", 404)
        content = OriginStore(self.store).load(connection, identifiers[0])
        if content.data != rfc8785.dumps(stored):
            raise ServiceFault("plan_content_mismatch", 409)
        record = dict(stored["plan"])
        validate_stored("PlanRevision", record)
        graph = ExpandedPlan(record["steps"], stored["parents"], record["methodRefs"])
        return record, graph

    def read(self, identity: AuthenticatedIdentity, goal: UUID) -> dict[str, Any]:
        """Read the current owner-private proposal; this does not authorise execution."""
        with self.store.pools.control.begin() as connection:
            self.goals._owner(connection, identity)
            self.goals.load(connection, goal)
            self.goals.require_accounting(connection, goal)
            run = self._run(connection, goal, "active")
            if run is None:
                raise ServiceFault("plan_unavailable", 404)
            return self._body(connection, run)[0]

    def _block(self, connection: Connection, row: dict[str, Any], reason: str) -> UUID:
        record = row["record"]
        key = uuid5(row["goal_id"], f"plan_block:{record['revision']}")
        capture = self.goals.accounting
        prepared = capture.prepare(
            connection,
            "plan_block",
            row["goal_id"],
            key,
            goal_accounting_state(row) if capture.active(connection) else None,
            request_sha256=digest(reason),
        )
        record.update(
            lifecycle="blocked",
            blockers=sorted(set(record.get("blockers", [])) | {reason}),
            revision=record["revision"] + 1,
            updatedAt=timestamp(datetime.now(UTC)),
        )
        self.goals.save(connection, row)
        if prepared is not None:
            capture.save(connection, prepared, goal_accounting_state(row))
        return key

    def plan(
        self,
        identity: AuthenticatedIdentity,
        goal: UUID,
        *,
        revise: bool = False,
        evaluation: UUID | None = None,
    ) -> dict[str, Any]:
        """Spend each root alternative before running it; retain failure and interrupted usage.

        Ordinary calls return the same active plan. Installed reassessment may
        explicitly request revision; accepted work retains its operation identity.
        """
        if not self.enabled:
            raise ServiceFault("planner_disabled", 403)
        with self._planning_lock:
            self._expire_selections(datetime.now(UTC))
            retained = self._planning_selections.get(goal)
            unavailable = goal in self._planning_now or (
                retained is not None
                and (retained.principal, retained.evaluation, retained.revise)
                != (identity.principal_id, evaluation, revise)
            )
            if not unavailable:
                self._planning_now.add(goal)
                if retained is not None:
                    retained.retryable = False
        if unavailable:
            with self.store.pools.control.begin() as connection:
                self._manage(connection, identity)
            raise ServiceFault("planning_in_progress", 409)
        try:
            result = self._plan(
                identity, goal, revise=revise, evaluation=evaluation, retry=retained
            )
            self._discard_selection(goal)
            return result
        except SQLAlchemyError:
            self._mark_retryable(goal)
            raise ServiceFault("storage_unavailable") from None
        except ServiceFault as error:
            if error.code in _PLANNING_RETRYABLE:
                self._mark_retryable(goal)
            raise
        finally:
            with self._planning_lock:
                self._planning_now.remove(goal)

    def _discard_selection(self, goal: UUID) -> None:
        with self._planning_lock:
            self._planning_selections.pop(goal, None)

    def _expire_selections(self, now: datetime) -> None:
        self._planning_selections = {
            goal: selected
            for goal, selected in self._planning_selections.items()
            if selected.complete_by > now
        }

    def _mark_retryable(self, goal: UUID) -> None:
        with self._planning_lock:
            selected = self._planning_selections.get(goal)
            if selected is not None:
                selected.retryable = True

    def retryable_evaluations(
        self, identity: AuthenticatedIdentity, goal: UUID | None
    ) -> list[UUID]:
        """Return this live holder's evaluation candidates for a fresh SQL fence."""
        with self._planning_lock:
            self._expire_selections(datetime.now(UTC))
            return [
                selected.evaluation
                for goal_id, selected in self._planning_selections.items()
                if (goal is None or goal_id == goal)
                and selected.evaluation is not None
                and selected.principal == identity.principal_id
                and selected.revise
                and selected.retryable
                and goal_id not in self._planning_now
            ]

    def _plan(
        self,
        identity: AuthenticatedIdentity,
        goal: UUID,
        *,
        revise: bool,
        evaluation: UUID | None,
        retry: _PlanningSelection | None,
    ) -> dict[str, Any]:
        published_attempt = self._publish_active(identity, goal, selection=retry)
        if retry is not None and (published_attempt is None or published_attempt != retry.attempt):
            self._publish_begin_retry(identity, goal, evaluation, retry)
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            row = self._goal(connection, goal)
            active = self._run(connection, goal, "active")
            selected_plan = active if not revise else None
            if retry is not None:
                if active is not None and active["attempt_id"] == retry.attempt:
                    self._require_selected_run(active, retry)
                    selected_plan = active
                else:
                    selected_plan = None
                    retained_run = self._run(connection, goal, "planning")
                    if retained_run is not None:
                        self._require_selected_run(retained_run, retry)
                    elif (
                        retry.attempt is not None
                        and connection.execute(
                            text("SELECT 1 FROM control.plan_runs WHERE attempt_id=:id"),
                            {"id": retry.attempt},
                        ).scalar_one_or_none()
                        is not None
                    ):
                        self._discard_selection(goal)
                        raise ServiceFault("planning_authority_unavailable", 403)
            elif evaluation is not None:
                prior = (
                    connection.execute(
                        text("SELECT * FROM control.plan_runs WHERE evaluation_id=:id"),
                        {"id": evaluation},
                    )
                    .mappings()
                    .one_or_none()
                )
                if prior is not None:
                    # Never turn recovery of a spent event attempt into a second attempt.
                    if prior["state"] != "active":
                        raise ServiceFault("planning_authority_unavailable", 403)
                    selected_plan = dict(prior)
            if selected_plan is not None:
                if selected_plan["attempt_id"] != published_attempt:
                    raise ServiceFault("journal_capture_pending")
                record, graph = self._body(connection, selected_plan)
                if retry is not None and graph.method_refs[:1] != [retry.method]:
                    raise ServiceFault("planning_authority_unavailable", 403)
                return record
            if retry is None and self._run(connection, goal, "planning"):
                raise ServiceFault("planning_in_progress", 409)
            methods = self._methods(connection)
            limits = self.policy.limits(connection, [row["inherited_limits"]])
            engine = HierarchicalPlanner(
                methods,
                max_steps=min(64, limits["expandedPlanSteps"]),
                max_depth=min(8, limits["methodDepth"]),
            )
            alternatives = engine.alternatives(row["record"]["goalTypeRef"])
            capturing = self.goals.accounting.active(connection)
            claim = self._evaluation_bound(connection, goal, evaluation) if evaluation else None
            if evaluation is not None and (
                claim is None or (retry is not None and claim != retry.claim_until)
            ):
                raise ServiceFault("planning_authority_unavailable", 403)
        if retry is not None:
            if retry.method not in alternatives:
                raise ServiceFault("method_unavailable", 409)
            alternatives = [retry.method]
        elif self.strategy:
            selected = self.strategy(bounded_model({"refs": alternatives})["refs"])
            keys = [rfc8785.dumps(ref) for ref in selected]
            if len(keys) != len(set(keys)) or not set(keys) <= {
                rfc8785.dumps(ref) for ref in alternatives
            }:
                raise ServiceFault("unapproved_strategy_output", 403)
            alternatives = selected
        reason = "no_approved_method"
        if evaluation is not None:
            alternatives = alternatives[:1]
        for ref in alternatives:
            earliest = datetime.now(UTC) + timedelta(seconds=limits["plannerSeconds"])
            selection = retry or _PlanningSelection(
                identity.principal_id,
                evaluation,
                revise,
                min(earliest, claim) if claim is not None else earliest,
                dict(ref),
                claim_until=claim,
            )
            if capturing:
                with self._planning_lock:
                    self._planning_selections[goal] = selection
            run = self.begin(
                identity,
                goal,
                revise=revise,
                evaluation=evaluation,
                selection=selection if capturing else None,
            )
            if not capturing:
                selection.candidate = run
                selection.complete_by = run["complete_by"]
            condition_inputs: dict[str, str] = {}
            condition_occurrences = count()
            condition_pending = False
            activating = False
            try:
                with self.store.pools.ordinary.begin() as connection:
                    self._manage(connection, identity)
                    row = self._goal(connection, goal)
                    value = self._input(connection, row)
                    definition = self.policy.require_definition(
                        connection, "goal_type", row["record"]["goalTypeRef"], pinned=True
                    )
                validate_instance(definition["inputSchema"], value, subject=goal)

                def condition(
                    check: dict[str, str],
                    goal_ref: dict[str, str] = row["record"]["goalRef"],
                    selected: _PlanningSelection = selection,
                    occurrences: Iterator[int] = condition_occurrences,
                    inputs: dict[str, str] = condition_inputs,
                ) -> str:
                    nonlocal condition_pending
                    try:
                        result, observed = self._condition(
                            identity,
                            goal,
                            goal_ref,
                            selected,
                            check,
                            next(occurrences),
                        )
                    except ServiceFault as error:
                        condition_pending = capturing and (
                            error.code.startswith("journal_") or error.code in _CONDITION_PENDING
                        )
                        raise
                    if observed is not None:
                        inputs[check["sha256"]] = observed
                    return result

                graph = engine.expand(ref, condition=condition)
                activating = True
                return self.activate(
                    identity, run["attempt_id"], graph, condition_inputs=condition_inputs
                )
            except ServiceFault as error:
                if condition_pending or (
                    capturing and activating and error.code in _PLANNING_RETRYABLE
                ):
                    raise
                with self.store.pools.ordinary.begin() as connection:
                    self._manage(connection, identity)
                    state = connection.execute(
                        text("SELECT state FROM control.plan_runs WHERE attempt_id=:id"),
                        {"id": run["attempt_id"]},
                    ).scalar_one()
                if state == "active":
                    raise  # SQL already committed; an exact retry recovers publication.
                reason = (
                    error.code
                    if error.code
                    in {
                        "method_not_applicable",
                        "input_evidence_missing",
                        "method_unavailable",
                        "registered_content_required",
                        "registered_plan_unavailable",
                        "content_quarantined",
                        "source_evidence_missing",
                        "content_expired",
                        "input_evidence_changed",
                    }
                    else "planning_unavailable"
                )
                self.abandon(identity, run["attempt_id"], reason)
                self._discard_selection(goal)
                if retry is not None:
                    raise ServiceFault(reason, 409) from None
        with self.store.pools.control.begin() as connection:
            self._manage(connection, identity)
            row = self._goal(connection, goal)
            if self._run(connection, goal, "active") or self._run(connection, goal, "planning"):
                raise ServiceFault("conflict", 409)
            key = self._block(connection, row, reason)
        self.goals.accounting.publish(key)
        raise ServiceFault(reason, 409)

    def begin(
        self,
        identity: AuthenticatedIdentity,
        goal: UUID,
        *,
        revise: bool = False,
        evaluation: UUID | None = None,
        selection: _PlanningSelection | None = None,
    ) -> dict[str, Any]:
        """Reserve one bounded attempt under the same lock as owner activation and budgets."""
        retained = self._publish_begin_retry(identity, goal, evaluation, selection)
        if retained is not None:
            with self.store.pools.ordinary.begin() as connection:
                self._manage(connection, identity)
                current = self._attempt(connection, retained["attempt_id"])
                if selection is not None:
                    self._require_selected_run(current, selection)
                return current
        exhausted = False
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            row = self._goal(connection, goal)
            check_disk(connection, dispatch=True)
            if self._run(connection, goal, "planning") or (
                not revise and self._run(connection, goal, "active")
            ):
                raise ServiceFault("planning_in_progress", 409)
            if evaluation is not None:
                admitted = self._evaluation_bound(connection, goal, evaluation)
                if (
                    admitted is None
                    or (selection is not None and admitted != selection.claim_until)
                    or connection.execute(
                        text("SELECT 1 FROM control.plan_runs WHERE evaluation_id=:id"),
                        {"id": evaluation},
                    ).scalar_one_or_none()
                ):
                    raise ServiceFault("planning_authority_unavailable", 403)
            budget = row["record"]["workBudget"]
            limits = self.policy.limits(connection, [row["inherited_limits"]])
            ceiling = budget["revisionLimit"]
            if row["record"]["kind"] != "standing":
                ceiling = min(ceiling, limits["goalRevisionUnits"])
            if budget["revisionsUsed"] >= ceiling:
                key = self._block(connection, row, "revision_allowance_exhausted")
                exhausted = True
            else:
                next_revision = budget["revisionsUsed"] + 1
                key = _begin_key(goal, next_revision, evaluation)
                capture = self.goals.accounting
                now = datetime.now(UTC)
                complete_by = now + timedelta(seconds=limits["plannerSeconds"])
                bounds = []
                if "deadline" in row["record"]:
                    bounds.append(datetime.fromisoformat(row["record"]["deadline"]))
                if evaluation is not None:
                    if not isinstance(admitted, datetime):
                        raise ServiceFault("planning_authority_unavailable", 403)
                    bounds.append(admitted)
                if selection is not None:
                    bounds.append(selection.complete_by)
                run: dict[str, Any] = dict(
                    attempt_id=uuid4(),
                    goal_id=goal,
                    holder=self.holder,
                    state="planning",
                    plan_id=uuid4(),
                    revision=next_revision,
                    complete_by=min([complete_by, *bounds]),
                    evaluation_id=evaluation,
                    created_at=now,
                )
                if selection is not None:
                    if selection.candidate is None:
                        selection.candidate = dict(run)
                        selection.complete_by = run["complete_by"]
                    else:
                        run = dict(selection.candidate)
                current_bound = run["created_at"] + timedelta(seconds=limits["plannerSeconds"])
                if (
                    run["revision"] != next_revision
                    or run["complete_by"] > min([current_bound, *bounds])
                    or run["complete_by"] <= now
                ):
                    raise ServiceFault("planning_authority_unavailable", 403)
                record = row["record"]
                advanced = record | {
                    "revision": record["revision"] + 1,
                    "updatedAt": timestamp(run["created_at"]),
                    "workBudget": budget | {"revisionsUsed": next_revision},
                }
                prepared = None
                if capture.active(connection):
                    request: dict[str, Any] = {"revise": revise}
                    if selection is not None:
                        request["methodRef"] = selection.method
                    prepared = capture.prepare(
                        connection,
                        "plan_begin",
                        goal,
                        key,
                        goal_accounting_state(row),
                        request_sha256=digest(request),
                        proposal=_plan_accounting_state(run, row | {"record": advanced}),
                    )
                if prepared is not None:
                    first = prepared.plan.proposal
                    if not isinstance(first, PlanAccountingState):
                        raise ServiceFault("journal_capture_pending")
                    if first.holderId != str(self.holder):
                        raise ServiceFault("planning_in_progress", 409)
                    run.update(
                        attempt_id=UUID(first.attemptId),
                        plan_id=UUID(first.planId),
                        holder=UUID(first.holderId),
                        created_at=datetime.fromisoformat(first.createdAt),
                        complete_by=datetime.fromisoformat(first.completeBy),
                    )
                    if selection is not None:
                        self._require_selected_run(run, selection)
                    current_bound = run["created_at"] + timedelta(seconds=limits["plannerSeconds"])
                    if datetime.now(UTC) >= run["complete_by"] or run["complete_by"] > min(
                        [current_bound, *bounds]
                    ):
                        raise ServiceFault("planning_authority_unavailable", 403)
                    advanced["updatedAt"] = first.createdAt
                    if _plan_accounting_state(run, row | {"record": advanced}) != first:
                        raise ServiceFault("journal_capture_pending")
                row["record"] = advanced
                self.goals.save(connection, row)
                charge(connection, 4096, 0)
                connection.execute(
                    text(
                        "INSERT INTO "
                        "control.plan_runs(attempt_id,goal_id,holder,state,plan_id,"
                        "revision,complete_by,evaluation_id,created_at) "
                        "VALUES (:attempt_id,:goal_id,:holder,:state,:plan_id,"
                        ":revision,:complete_by,:evaluation_id,:created_at)"
                    ),
                    run,
                )
                if prepared is not None:
                    capture.save(connection, prepared, _plan_accounting_state(run, row))
        self.goals.accounting.publish(key)
        if exhausted:
            raise ServiceFault("revision_allowance_exhausted", 409)
        if run["holder"] != self.holder:
            raise ServiceFault("planning_in_progress", 409)
        return run

    def _evaluation_bound(
        self, connection: Connection, goal: UUID, evaluation: UUID, *, revised: bool = False
    ) -> datetime | None:
        bound = connection.execute(
            text(
                "SELECT claim_until FROM control.goal_evaluations WHERE evaluation_id=:id "
                "AND goal_id=:goal AND holder=:holder "
                "AND ((NOT :revised AND state='evaluating') "
                "OR (:revised AND state='done' AND outcome='revised')) "
                "AND claim_until>clock_timestamp()"
            ),
            {"id": evaluation, "goal": goal, "holder": self.holder, "revised": revised},
        ).scalar_one_or_none()
        return bound if isinstance(bound, datetime) else None

    def _publish_begin_retry(
        self,
        identity: AuthenticatedIdentity,
        goal: UUID,
        evaluation: UUID | None,
        selection: _PlanningSelection | None,
    ) -> dict[str, Any] | None:
        """Publish the first committed attempt while preserving its original holder."""
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            if not self.goals.accounting.active(connection):
                return None
            run = self._run(connection, goal, "planning")
            if run is not None and selection is not None:
                self._require_selected_claim(connection, goal, selection)
        if run is not None:
            if run["holder"] != self.holder or run["evaluation_id"] != evaluation:
                raise ServiceFault("planning_in_progress", 409)
            if selection is not None:
                self._require_selected_run(run, selection)
            key = _begin_key(goal, run["revision"], evaluation)
            publish_storage_quota(self.store, key)
            self.goals.accounting.publish(key)
        return run

    def _require_selected_run(self, run: dict[str, Any], selection: _PlanningSelection) -> None:
        candidate = selection.candidate
        if (
            candidate is None
            or run["holder"] != self.holder
            or any(
                run[field] != candidate[field]
                for field in (
                    "attempt_id",
                    "plan_id",
                    "goal_id",
                    "evaluation_id",
                    "complete_by",
                    "revision",
                    "created_at",
                )
            )
        ):
            raise ServiceFault("planning_authority_unavailable", 403)

    def _require_selected_claim(
        self,
        connection: Connection,
        goal: UUID,
        selection: _PlanningSelection,
        *,
        revised: bool = False,
    ) -> None:
        if (
            selection.evaluation is not None
            and self._evaluation_bound(connection, goal, selection.evaluation, revised=revised)
            != selection.claim_until
        ):
            raise ServiceFault("planning_authority_unavailable", 403)

    def _condition(
        self,
        identity: AuthenticatedIdentity,
        goal: UUID,
        goal_ref: dict[str, str],
        selection: _PlanningSelection,
        check: dict[str, str],
        occurrence: int,
    ) -> tuple[str, str | None]:
        decisions = self.decisions
        if (
            decisions is None
            or decisions.catalog.decision(check).registration["role"] != "planning_condition"
        ):
            return "error", None
        attempt = selection.attempt
        if attempt is None:
            raise ServiceFault("planning_authority_unavailable", 403)
        invocation = decision_invocation_id(
            "planning_condition", str(attempt), selection.method, occurrence, check
        )

        def current(connection: Connection) -> tuple[Any, str]:
            self._manage(connection, identity)
            run = self._attempt(connection, attempt)
            if (run["goal_id"], run["evaluation_id"], run["complete_by"]) != (
                goal,
                selection.evaluation,
                selection.complete_by,
            ):
                raise ServiceFault("planning_authority_unavailable", 403)
            self._require_selected_claim(connection, goal, selection)
            self.policy.require_definition(connection, "planning_method", selection.method)
            supplied, references = self._condition_content(connection, goal, check)
            observed = digest({"value": supplied, "references": list(references)})
            previous = selection.conditions.setdefault(invocation, observed)
            if observed != previous:
                raise ServiceFault("condition_evidence_changed", 403)
            return supplied, observed

        def guard(connection: Connection) -> None:
            current(connection)

        with self.store.pools.ordinary.begin() as connection:
            supplied, observed = current(connection)
        result = decisions.evaluate_condition(
            invocation,
            check,
            {"kind": "goal", "goalRef": goal_ref},
            supplied,
            selection.complete_by,
            guard=guard,
        )
        return result, observed

    def _attempt(self, connection: Connection, attempt: UUID) -> dict[str, Any]:
        row = (
            connection.execute(
                text("SELECT * FROM control.plan_runs WHERE attempt_id=:id"), {"id": attempt}
            )
            .mappings()
            .one_or_none()
        )
        if (
            row is None
            or row["holder"] != self.holder
            or row["state"] != "planning"
            or datetime.now(UTC) >= row["complete_by"]
        ):
            raise ServiceFault("planning_authority_unavailable", 403)
        if row["created_at"] is None:
            raise ServiceFault("content_quarantined", 409)
        self._goal(connection, row["goal_id"])
        return dict(row)

    def condition_guard(self, connection: Connection, context: dict[str, Any]) -> None:
        """Fence decision workers to this runtime's still-current planning attempt."""
        if context.get("kind") != "goal" or context["goalRef"]["agentId"] != str(self.goals.agent):
            raise ServiceFault("planning_authority_unavailable", 403)
        run = self._run(connection, UUID(context["goalRef"]["goalId"]), "planning")
        if run is not None:
            self._attempt(connection, run["attempt_id"])
            return
        active = self._run(connection, UUID(context["goalRef"]["goalId"]), "active")
        if active is None:
            raise ServiceFault("planning_authority_unavailable", 403)
        _, graph = self._body(connection, active)
        self._approved(connection, active, graph)

    def _publish_active(
        self,
        identity: AuthenticatedIdentity,
        goal: UUID,
        *,
        selection: _PlanningSelection | None = None,
    ) -> UUID | None:
        """Recover committed activation publication without creating another planning attempt."""
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            self._goal(connection, goal, check_accounting=False)
            active = self._run(connection, goal, "active")
            if (
                active is not None
                and selection is not None
                and active["attempt_id"] == selection.attempt
            ):
                self._require_selected_run(active, selection)
                self._require_selected_claim(connection, goal, selection, revised=True)
                root = connection.execute(
                    text(
                        "SELECT body#>'{plan,methodRefs,0}' FROM payload.plan_bodies "
                        "WHERE attempt_id=:id"
                    ),
                    {"id": selection.attempt},
                ).scalar_one_or_none()
                if root != selection.method:
                    raise ServiceFault("planning_authority_unavailable", 403)
        if active is None:
            return None
        attempt = UUID(str(active["attempt_id"]))
        self._publish_activation(attempt)
        return attempt

    def _publish_activation(self, attempt: UUID) -> None:
        """Recover the exact activation charge, goal transition and retained plan body."""
        owner = uuid5(attempt, "plan_activate")
        capture = self.goals.accounting
        agent = self.goals.agent
        capture.publish(quota_change_id(owner, agent, "storage", agent))
        capture.publish(owner)
        publish_records(self.store, (RecordAdmission("plan_body", str(attempt), "0" * 64),))

    def _activated(
        self,
        identity: AuthenticatedIdentity,
        attempt: UUID,
        graph: ExpandedPlan,
        conditions: dict[str, str],
    ) -> dict[str, Any] | None:
        """Recover only an exact retained activation after checking current owner authority."""
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            active = (
                connection.execute(
                    text("SELECT * FROM control.plan_runs WHERE attempt_id=:id AND state='active'"),
                    {"id": attempt},
                )
                .mappings()
                .one_or_none()
            )
            if active is None:
                return None
            self._goal(connection, active["goal_id"], check_accounting=False)
            existing = connection.execute(
                text("SELECT body FROM payload.plan_bodies WHERE attempt_id=:id"), {"id": attempt}
            ).scalar_one_or_none()
            if existing is None or (
                ExpandedPlan(
                    existing["plan"]["steps"], existing["parents"], existing["plan"]["methodRefs"]
                )
                != graph
                or dict(active["condition_inputs"] or {}) != conditions
            ):
                raise ServiceFault("conflict", 409)
        self._publish_activation(attempt)
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            current = self._run(connection, active["goal_id"], "active")
            if current is None or current["attempt_id"] != attempt:
                raise ServiceFault("planning_authority_unavailable", 403)
            record, retained = self._body(connection, current)
            if retained != graph or dict(current["condition_inputs"] or {}) != conditions:
                raise ServiceFault("conflict", 409)
            self._approved(connection, current, retained)
            return record

    def activate(
        self,
        identity: AuthenticatedIdentity,
        attempt: UUID,
        graph: ExpandedPlan,
        *,
        condition_inputs: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Commit a validated expansion atomically with its goal reference; no wire proposals."""
        # Retention runs outside the transaction. Keep the originally observed
        # pins independent of both the caller's mapping and the reloaded run.
        observed_conditions = dict(condition_inputs or {})
        recovered = self._activated(identity, attempt, graph, observed_conditions)
        if recovered is not None:
            return recovered
        capture = self.goals.accounting
        key = uuid5(attempt, "plan_activate")
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            run = self._attempt(connection, attempt)
            validate_graph(graph.steps)
            run["condition_inputs"] = observed_conditions
            self._approved(connection, run, graph)
            if not graph.method_refs:
                raise ServiceFault("unapproved_plan", 403)
            definitions = [
                self.policy.require_definition(connection, "planning_method", ref)
                for ref in graph.method_refs
            ]
            row = self._goal(connection, run["goal_id"])
            if definitions[0]["goalTypeRef"] != row["record"]["goalTypeRef"]:
                raise ServiceFault("wrong_goal_type", 403)
            limits = self.policy.limits(connection, [row["inherited_limits"]])
            rebuilt = HierarchicalPlanner(
                definitions,
                max_steps=min(64, limits["expandedPlanSteps"]),
                max_depth=min(8, limits["methodDepth"]),
            ).expand(graph.method_refs[0], condition=lambda _: "matched")
            if rebuilt != graph:
                raise ServiceFault("unapproved_plan", 403)
            row = self._goal(connection, run["goal_id"])
            record = dict(
                planId=str(run["plan_id"]),
                revision=run["revision"],
                goalRef=row["record"]["goalRef"],
                createdAt=timestamp(run["created_at"]),
                methodRefs=graph.method_refs,
                selectionReason="approved_method_preference",
                steps=graph.steps,
            )
            validate_record("PlanRevision", record)
            encoded = rfc8785.dumps({"plan": record, "parents": graph.parents})
            if len(encoded) > 262144:
                raise ServiceFault("payload_too_large", 413)
            _, input_refs = self._input_content(connection, row)
            references = list(input_refs)
            for definition in definitions:
                for check in definition["conditionRefs"]:
                    _, supplied_refs = self._condition_content(connection, run["goal_id"], check)
                    references.extend(supplied_refs)
            references = list({rfc8785.dumps(ref): ref for ref in references}.values())
            sources = tuple(registered_content(self.store, connection, ref) for ref in references)
            until = min(
                [
                    run["created_at"]
                    + timedelta(seconds=self.store.settings.input_retention_seconds),
                    *(
                        RetentionLedger(self.store).bound(connection, source.artifact_id)
                        for source in sources
                    ),
                ]
            )
            classification = sources[0].retention["classification"] if sources else "internal"
            encoded = rfc8785.dumps(
                {"plan": record, "parents": graph.parents, "inputRefs": list(input_refs)}
            )
            if len(encoded) > 262144:
                raise ServiceFault("payload_too_large", 413)
            snapshot = decode_body(encoded)
            record = dict(snapshot["plan"])
            graph = ExpandedPlan(record["steps"], snapshot["parents"], record["methodRefs"])
            before = _plan_accounting_state(run, row) if capture.active(connection) else None
            prepared = capture.prepare(
                connection,
                "plan_activate",
                run["goal_id"],
                key,
                before,
                request_sha256=digest({"body": snapshot, "conditions": observed_conditions}),
            )
        reference = self._retain_plan_content(
            identity,
            encoded,
            tuple(references),
            until,
            classification,
            record_id("plan_body", self.store.settings.instance_id, f"{attempt}/content"),
        )

        def authorize_plan(connection: Connection) -> None:
            self._manage(connection, identity)
            current = self._attempt(connection, attempt)
            current["condition_inputs"] = observed_conditions
            self._approved(connection, current, graph)
            registered_content(
                self.store, connection, reference, expected=snapshot, check_value=True
            )

        admission = RecordAdmission(
            "plan_body",
            str(attempt),
            digest(snapshot),
            source_bounds=(until,),
            source_bindings=reference,
            collected_at=run["created_at"],
        )
        prepare_records(self.store, (admission,), authorize_plan)
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            run = self._attempt(connection, attempt)
            run["condition_inputs"] = observed_conditions
            self._approved(connection, run, graph)
            row = self._goal(connection, run["goal_id"])
            if prepared is not None and _plan_accounting_state(run, row) != before:
                raise ServiceFault("conflict", 409)
            _, current_input_refs = self._input_content(connection, row)
            if current_input_refs != input_refs:
                raise ServiceFault("input_evidence_changed", 409)
            current_sources = tuple(
                registered_content(self.store, connection, ref) for ref in references
            )
            content = registered_content(
                self.store,
                connection,
                reference,
                expected=snapshot,
                check_value=True,
                sources=current_sources,
            )
            bind_quota_owner(connection, key, admission.binding)
            bind_journal(
                self.store,
                connection,
                "plan_body",
                attempt,
                (content,),
                first_collected_at=run["created_at"],
            )
            complete_record(
                self.store,
                connection,
                "plan_body",
                str(attempt),
                encoded,
                reference,
                until=until,
                binding=admission.binding,
            )
            charge(connection, 4096, len(encoded))
            connection.execute(
                text("INSERT INTO payload.plan_bodies VALUES (:id,CAST(:body AS jsonb))"),
                {"id": attempt, "body": encoded.decode()},
            )
            self._attempt(connection, attempt)
            previous = self._run(connection, run["goal_id"], "active")
            if previous:
                self._retain_steps(connection, previous, run, graph)
                connection.execute(
                    text("UPDATE control.plan_runs SET state='superseded' WHERE attempt_id=:id"),
                    {"id": previous["attempt_id"]},
                )
            activated = connection.execute(
                text(
                    "UPDATE control.plan_runs SET state='active',method_refs=CAST(:refs AS jsonb), "
                    "condition_inputs=CAST(:conditions AS jsonb) WHERE attempt_id=:id "
                    "AND complete_by>clock_timestamp() RETURNING attempt_id"
                ),
                {
                    "id": attempt,
                    "refs": rfc8785.dumps(graph.method_refs).decode(),
                    "conditions": rfc8785.dumps(run["condition_inputs"]).decode(),
                },
            ).scalar_one_or_none()
            if activated is None:
                raise ServiceFault("planning_authority_unavailable", 403)
            planning_reasons = {
                "no_approved_method",
                "planning_unavailable",
                "method_not_applicable",
                "input_evidence_missing",
                "method_unavailable",
                "registered_content_required",
                "registered_plan_unavailable",
                "content_quarantined",
                "source_evidence_missing",
                "content_expired",
                "input_evidence_changed",
            }
            blockers = [
                reason
                for reason in row["record"].get("blockers", [])
                if reason not in planning_reasons
            ]
            row["record"].update(
                currentPlanRef={"planId": record["planId"], "revision": record["revision"]},
                lifecycle="blocked" if blockers else "active",
                blockers=blockers,
                revision=row["record"]["revision"] + 1,
                updatedAt=timestamp(datetime.now(UTC)),
            )
            self.goals.save(connection, row)
            if prepared is not None:
                retained = connection.execute(
                    text(
                        "SELECT operation_id::text FROM control.plan_steps "
                        "WHERE attempt_id=:id ORDER BY 1"
                    ),
                    {"id": attempt},
                ).scalars()
                retained_checks = connection.execute(
                    text(
                        "SELECT invocation_id::text FROM control.plan_checks "
                        "WHERE attempt_id=:id ORDER BY 1"
                    ),
                    {"id": attempt},
                ).scalars()
                capture.save(
                    connection,
                    prepared,
                    _plan_accounting_state(
                        run | {"state": "active"},
                        row,
                        predecessor=previous["attempt_id"] if previous else None,
                        retained_operations=list(retained),
                        retained_check_invocations=list(retained_checks),
                    ),
                )
            if run.get("evaluation_id") is not None:
                connection.execute(
                    text(
                        "UPDATE control.goal_evaluations SET state='done',outcome='revised' "
                        "WHERE evaluation_id=:id"
                    ),
                    {"id": run["evaluation_id"]},
                )
        capture.publish(key)
        publish_records(self.store, (admission,))
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            require_record(self.store, connection, "plan_body", str(attempt))
        return record

    def _retain_steps(
        self,
        connection: Connection,
        previous: dict[str, Any],
        run: dict[str, Any],
        graph: ExpandedPlan,
    ) -> None:
        """Carry prepared/accepted/uncertain work exactly; revisions cannot replay it.

        A changed or removed started step is rejected. It needs an explicit owner
        resolution rather than guessing that accepted remote work has stopped.
        Old sessions remain observable but cannot dispatch fresh work.
        """
        _, old = self._body(connection, previous)
        before = {step["stepId"]: step for step in old.steps}
        after = {step["stepId"]: step for step in graph.steps}
        names = list(
            connection.execute(
                text(
                    "SELECT step_id FROM control.plan_steps WHERE attempt_id=:id UNION "
                    "SELECT step_id FROM control.plan_checks WHERE attempt_id=:id"
                ),
                {"id": previous["attempt_id"]},
            ).scalars()
        )
        retained = set(names)
        pending = list(names)
        while pending:
            name = pending.pop()
            required = [edge["stepId"] for edge in before[name]["dependencies"]]
            if name in old.parents:
                required.append(old.parents[name])
            for dependency in required:
                if dependency not in retained:
                    retained.add(dependency)
                    pending.append(dependency)
        for name in retained:
            if before.get(name) != after.get(name) or old.parents.get(name) != graph.parents.get(
                name
            ):
                raise ServiceFault("retained_step_conflict", 409)
        steps = connection.execute(
            text("SELECT count(*) FROM control.plan_steps WHERE attempt_id=:id"),
            {"id": previous["attempt_id"]},
        ).scalar_one()
        checks = connection.execute(
            text("SELECT count(*) FROM control.plan_checks WHERE attempt_id=:id"),
            {"id": previous["attempt_id"]},
        ).scalar_one()
        charge(connection, steps * 8192 + checks * 4096, 0)
        params = {"old": previous["attempt_id"], "new": run["attempt_id"]}
        connection.execute(
            text(
                "INSERT INTO control.plan_steps SELECT :new,step_id,operation_id,artifact_id,"
                "started_at,accept_by,input_due_by,complete_by,released FROM control.plan_steps "
                "WHERE attempt_id=:old"
            ),
            params,
        )
        connection.execute(
            text(
                "INSERT INTO control.plan_checks SELECT :new,step_id,invocation_id,input_sha256,"
                "state,check_invocations FROM control.plan_checks WHERE attempt_id=:old"
            ),
            params,
        )

    def abandon(
        self, identity: AuthenticatedIdentity, attempt: UUID, reason: str = "planning_interrupted"
    ) -> None:
        """Close interrupted proposals without refunding a revision."""
        capture = self.goals.accounting
        key = uuid5(attempt, "plan_abandon")
        with self.store.pools.control.begin() as connection:
            self._manage(connection, identity)
            capturing = capture.active(connection)
            row = (
                connection.execute(
                    text("SELECT * FROM control.plan_runs WHERE attempt_id=:id"), {"id": attempt}
                )
                .mappings()
                .one_or_none()
            )
            if row is None or (
                row["state"] != "planning" and not (row["state"] == "obstacle" and capturing)
            ):
                raise ServiceFault("conflict", 409)
            if row["holder"] != self.holder and datetime.now(UTC) < row["complete_by"]:
                raise ServiceFault("planning_in_progress", 409)
            if row["state"] == "planning":
                self.close_attempt(connection, dict(row), reason)
            goal = row["goal_id"]
        capture.publish(key)
        if capturing:
            with self.store.pools.control.begin() as connection:
                self._manage(connection, identity)
                capture.require(connection, "goals", goal)

    def close_attempt(self, connection: Connection, run: dict[str, Any], reason: str) -> UUID:
        """Close one spent attempt for either its holder or the elapsed-attempt controller."""
        if reason not in {
            "planning_interrupted",
            "planning_unavailable",
            "method_not_applicable",
            "input_evidence_missing",
            "method_unavailable",
        }:
            reason = "planning_unavailable"
        attempt, goal = run["attempt_id"], run["goal_id"]
        key = uuid5(attempt, "plan_abandon")
        capture = self.goals.accounting
        row = self.goals.load(connection, goal)
        prepared = capture.prepare(
            connection,
            "plan_abandon",
            goal,
            key,
            _plan_accounting_state(run, row) if capture.active(connection) else None,
            mandatory=datetime.now(UTC) >= run["complete_by"],
            request_sha256=digest(reason),
        )
        connection.execute(
            text(
                "UPDATE control.plan_runs SET state='obstacle',reason=:reason WHERE attempt_id=:id"
            ),
            {"id": attempt, "reason": reason},
        )
        if prepared is not None:
            capture.save(
                connection, prepared, _plan_accounting_state(run | {"state": "obstacle"}, row)
            )
        return key

    def _outcomes(
        self,
        connection: Connection,
        run: dict[str, Any],
        graph: ExpandedPlan,
        *,
        include_checks: bool = True,
        release_capacity: bool = False,
    ) -> tuple[dict[str, str], dict[str, Any], int]:
        outcomes: dict[str, str] = {}
        outputs: dict[str, Any] = {}
        occupied = 0
        captured = self.goals.accounting.active(connection)
        releasable: dict[str, Any] | None = None
        rows = read_locked(
            connection,
            "SELECT * FROM control.plan_steps WHERE attempt_id=:id",
            {"id": run["attempt_id"]},
        )
        for row in rows:
            name = row["step_id"]
            outcomes[name] = "pending"
            observed = self.evidence(connection, run["goal_id"], name) if self.evidence else None
            search = read_locked_value(
                connection,
                "SELECT record FROM control.work_searches WHERE goal_id=:goal AND "
                "operation_id=:operation",
                {"goal": run["goal_id"], "operation": row["operation_id"]},
            )
            lifecycle = self.goals.load(connection, run["goal_id"])["record"]["lifecycle"]
            stopped_goal = lifecycle not in {"active", "blocked"}
            never_sent = (
                search is None
                and (stopped_goal or datetime.now(UTC) >= row["accept_by"])
                and self._no_unknown_attempts(connection, run["goal_id"], row["operation_id"])
            )
            never_accepted = (
                search is not None
                and search.get("state") == "unfulfilled"
                and "taskRef" not in search
                and self._no_unknown_attempts(connection, run["goal_id"], row["operation_id"])
            )
            ended = (
                search is not None
                and observed is None
                and lifecycle in TERMINAL_GOALS
                and self._no_unknown_attempts(connection, run["goal_id"], row["operation_id"])
            )
            if never_sent or never_accepted or ended:
                if not captured:
                    self._release_step(connection, run["attempt_id"], name)
                elif not row["released"]:
                    releasable = releasable or dict(row)
                    occupied += 1
                outcomes[name] = "unfulfilled"
                continue
            if observed is None or search is None or search.get("taskRef") != observed.task_ref:
                if not row["released"]:
                    occupied += 1
                continue
            settled = observed.settled and self._no_unknown_attempts(
                connection, run["goal_id"], row["operation_id"], current=search.get("actionId")
            )
            if settled and not row["released"]:
                if not captured:
                    self._release_step(connection, run["attempt_id"], name)
                else:
                    releasable = releasable or dict(row)
                    occupied += 1
            elif not row["released"]:
                occupied += 1
            if (
                observed.execution_completed
                and observed.schema_passed
                and observed.output_ref is not None
            ):
                try:
                    content = registered_content(
                        self.store,
                        connection,
                        observed.output_ref,
                        expected=observed.output,
                        check_value=True,
                    )
                except ServiceFault:
                    continue
                outcomes[name] = "application" if observed.application_passed else "schema_only"
                outputs[name] = bounded_model({"output": decode_value(content.data)})["output"]
        if not include_checks:
            return outcomes, outputs, occupied
        checks = read_locked(
            connection,
            "SELECT * FROM control.plan_checks WHERE attempt_id=:id",
            {"id": run["attempt_id"]},
        )
        pending = {check["step_id"]: check for check in checks}
        for _ in range(len(pending)):
            for name in list(pending):
                if name not in graph.ready(outcomes):
                    continue
                check = pending.pop(name)
                outcomes[name] = "unverified"
                value = self._subgoal_input(connection, run, graph, name, outputs)
                if check["state"] == "matched" and digest(value) == check["input_sha256"]:
                    outcomes[name] = "application"
                    outputs[name] = value
        if release_capacity and releasable is not None:
            self._capture_observed_release(connection, run, releasable)
        return outcomes, outputs, occupied

    def ready(self, identity: AuthenticatedIdentity, goal: UUID) -> list[str]:
        """Expose ready independent capability steps, while subgoal checks remain explicit."""
        self._publish_observed_release_retry(identity, goal)
        with self.store.pools.ordinary.begin() as connection:
            self.goals._owner(connection, identity)
            self._goal(connection, goal)
            run = self._run(connection, goal, "active")
            if run is None:
                raise ServiceFault("plan_unavailable", 404)
            _, graph = self._body(connection, run)
            self._approved(connection, run, graph)
            outcomes, _, _ = self._outcomes(connection, run, graph, release_capacity=True)
            return graph.ready(outcomes)

    def _publish_observed_release_retry(self, identity: AuthenticatedIdentity, goal: UUID) -> None:
        capture = self.goals.accounting
        with self.store.pools.ordinary.begin() as connection:
            if not capture.active(connection):
                return
            self.goals._owner(connection, identity)
            pending = connection.execute(
                text("""
                SELECT change_id FROM control.recovery_accounting_changes
                WHERE family='goals' AND subject=:goal AND terminal_receipt IS NULL
                AND capsule->'plan'->>'operation'='plan_step_release'
                ORDER BY ordinal LIMIT 1
            """),
                {"goal": goal},
            ).scalar_one_or_none()
        if pending is not None:
            capture.publish(pending)

    def _capture_observed_release(
        self, connection: Connection, run: dict[str, Any], step: dict[str, Any]
    ) -> None:
        """Release a settled step without counting the slot before terminal custody."""
        capture = self.goals.accounting
        goal, identifier = run["goal_id"], step["step_id"]
        key = uuid5(step["operation_id"], "plan_step_release")
        row = self.goals.load(connection, goal)
        before = _plan_accounting_state(
            run, row, _step_accounting_facts(identifier, step, released=False)
        )
        prepared = capture.prepare(connection, "plan_step_release", goal, key, before)
        self._release_step(connection, run["attempt_id"], identifier)
        if prepared is not None:
            capture.save(
                connection,
                prepared,
                _plan_accounting_state(
                    run, row, _step_accounting_facts(identifier, step, released=True)
                ),
            )
            capture.publish_after_commit(connection, key)

    def prepare_step(
        self, identity: AuthenticatedIdentity, goal: UUID, identifier: str, artifact: UUID
    ) -> PlanStepSession:
        """Bind staged permitted input and a stable operation before any network dispatch."""
        capacity_proof = self._prepare_step_capacity(identity, goal, identifier, artifact)
        capture = self.goals.accounting
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            self._goal(connection, goal)
            run = self._run(connection, goal, "active")
            if run is None:
                raise ServiceFault("plan_unavailable", 404)
            _, graph = self._body(connection, run)
            self._approved(connection, run, graph)
            session = PlanStepSession(run["attempt_id"], identifier)
            existing = (
                connection.execute(
                    text(
                        "SELECT artifact_id,released FROM control.plan_steps "
                        "WHERE attempt_id=:id AND step_id=:step"
                    ),
                    {"id": session.attempt_id, "step": identifier},
                )
                .mappings()
                .one_or_none()
            )
            if existing is not None:
                if existing["released"]:
                    raise ServiceFault("plan_step_closed", 409)
                if existing["artifact_id"] != artifact:
                    raise ServiceFault("conflict", 409)
                return session
            outcomes, outputs, occupied = self._outcomes(connection, run, graph)
            if identifier not in graph.ready(outcomes):
                raise ServiceFault("plan_dependency_unverified", 409)
            step = next(step for step in graph.steps if step["stepId"] == identifier)
            if step["kind"] != "capability":
                raise ServiceFault("subgoal_check_required", 409)
            row = self._goal(connection, goal)
            limits = self.policy.limits(connection, [row["inherited_limits"]])
            capture.require_aggregate(connection, _RELEASED_STEP_SELECTION, capacity_proof)
            total = 0
            held = list(
                connection.execute(
                    text(
                        "SELECT DISTINCT r.* FROM control.plan_runs r "
                        "JOIN control.plan_steps s USING(attempt_id) "
                        "WHERE NOT s.released AND r.state='active'"
                    )
                ).mappings()
            )
            for retained in held:
                _, other_graph = self._body(connection, dict(retained))
                _, _, count = self._outcomes(
                    connection, dict(retained), other_graph, include_checks=False
                )
                total += count
            if occupied >= limits["rootOutstandingLimit"] or total >= limits["runningTaskLimit"]:
                raise ServiceFault("busy", 429)
            source = OriginStore(self.store).load(connection, artifact)
            content = decode_body(source.data)
            self._validate_scopes(connection, graph, identifier, row, outputs)
            expected = bind_inputs(graph, identifier, self._input(connection, row), outputs)
            if content.get("inputDelivery") != {"mode": "inline", "input": expected}:
                raise ServiceFault("plan_input_mismatch", 403)
            now = datetime.now(UTC)
            complete = now + timedelta(seconds=limits["completionSeconds"])
            if "deadline" in row["record"]:
                complete = min(complete, datetime.fromisoformat(row["record"]["deadline"]))
            accept = min(complete, now + timedelta(seconds=limits["acceptanceSeconds"]))
            due = min(complete, now + timedelta(seconds=limits["inputDeliverySeconds"]))
            key = uuid5(session.attempt_id, f"plan_step_prepare:{digest(identifier)}")
            operation = uuid4()
            reservation: dict[str, Any] = dict(
                operation_id=operation,
                started_at=now,
                accept_by=accept,
                input_due_by=due,
                complete_by=complete,
            )
            prepared = None
            if capture.active(connection):
                before = _plan_accounting_state(run, row)
                proposed_step = _step_accounting_facts(identifier, reservation, released=False)
                prepared = capture.prepare(
                    connection,
                    "plan_step_prepare",
                    goal,
                    key,
                    before,
                    request_sha256=digest({"step": identifier, "artifactId": str(artifact)}),
                    proposal=before.model_copy(update={"step": proposed_step}),
                )
            if prepared is not None:
                first = prepared.plan.proposal
                if not isinstance(first, PlanAccountingState) or first.step is None:
                    raise ServiceFault("journal_capture_pending")
                reservation = _first_step_reservation(first.step, identifier, limits, row)
                if _plan_accounting_state(run, row, first.step) != first:
                    raise ServiceFault("journal_capture_pending")
            charge(connection, 8192, 0)
            connection.execute(
                text(
                    "INSERT INTO control.plan_steps VALUES "
                    "(:id,:step,:operation,:artifact,:now,:accept,:due,:complete,false)"
                ),
                dict(
                    id=session.attempt_id,
                    step=identifier,
                    operation=reservation["operation_id"],
                    artifact=artifact,
                    now=reservation["started_at"],
                    accept=reservation["accept_by"],
                    due=reservation["input_due_by"],
                    complete=reservation["complete_by"],
                ),
            )
            if prepared is not None:
                step_facts = _step_accounting_facts(identifier, reservation, released=False)
                capture.save(connection, prepared, _plan_accounting_state(run, row, step_facts))
        capture.publish(key)
        return session

    @staticmethod
    def _verify_released_step_slots(rows: Iterable[AuthenticatedRelay]) -> None:
        """Join captured step releases to their exact operation, clocks and source hold."""
        settled_preparations: set[UUID] = set()
        proved_releases: set[UUID] = set()
        for source, capsule in rows:
            after, operation = capsule.after, capsule.plan.operation
            prepares = operation == "plan_step_prepare"
            if (
                source["exact_gap"]
                or not source["released"]
                or not isinstance(after, PlanAccountingState)
                or after.step is None
                or str(source["source_goal"]) != after.goal.goalId
                or str(source["attempt_id"]) != after.attemptId
                or after.step
                != _step_accounting_facts(source["step_id"], dict(source), released=not prepares)
            ):
                raise ServiceFault("journal_capture_pending")
            operation_id = source["operation_id"]
            if prepares:
                key = uuid5(source["attempt_id"], f"plan_step_prepare:{after.step.stepSha256}")
                settled_preparations.add(operation_id)
            else:
                before = capsule.plan.before
                if not isinstance(before, PlanAccountingState) or (
                    before
                    != after.model_copy(
                        update={"step": after.step.model_copy(update={"released": False})}
                    )
                ):
                    raise ServiceFault("journal_capture_pending")
                key = uuid5(operation_id, operation)
                proved_releases.add(operation_id)
            if str(key) != capsule.plan.changeId:
                raise ServiceFault("journal_capture_pending")
        if settled_preparations - proved_releases:
            raise ServiceFault("journal_capture_pending")

    def _prepare_step_capacity(
        self, identity: AuthenticatedIdentity, goal: UUID, identifier: str, artifact: UUID
    ) -> AggregateProof | ServiceFault | None:
        """Publish an exact retry or verify fresh capacity outside the owner lock."""
        capture = self.goals.accounting
        with self.store.pools.ordinary.begin() as connection:
            if not capture.active(connection):
                return None
            self._manage(connection, identity)
            run = self._run(connection, goal, "active")
            if run is None:
                return None
            expected = connection.execute(
                text("""
                SELECT artifact_id FROM control.plan_steps WHERE attempt_id=:id
                AND step_id=:step AND NOT released
            """),
                {"id": run["attempt_id"], "step": identifier},
            ).scalar_one_or_none()
            if expected is not None and expected != artifact:
                raise ServiceFault("conflict", 409)
        if expected is not None:
            capture.publish(uuid5(run["attempt_id"], f"plan_step_prepare:{digest(identifier)}"))
            return None
        return capture.prepare_aggregate(_RELEASED_STEP_SELECTION, self._verify_released_step_slots)

    def scope(self, connection: Connection, opaque: object) -> WorkSearchScope:
        """Reconstruct stable lineage for observation; dispatch adds its current-authority fence."""
        if not isinstance(opaque, PlanStepSession) or self.peer_identity is None:
            raise ServiceFault("planning_authority_unavailable", 403)
        # One dispatch proves the same step in many transactions.
        expect_reads(connection, ("plan_step", opaque.attempt_id, opaque.step_id))
        run = read_locked_row(
            connection,
            "SELECT * FROM control.plan_runs WHERE attempt_id=:id "
            "AND state IN ('active','superseded')",
            {"id": opaque.attempt_id},
        )
        if run is None:
            raise ServiceFault("planning_authority_unavailable", 403)
        _, graph = self._body(connection, dict(run))
        row = read_locked_row(
            connection,
            "SELECT * FROM control.plan_steps WHERE attempt_id=:id AND step_id=:step",
            {"id": opaque.attempt_id, "step": opaque.step_id},
        )
        if row is None:
            raise ServiceFault("planning_authority_unavailable", 403)
        step = next(step for step in graph.steps if step["stepId"] == opaque.step_id)
        return WorkSearchScope(
            scope_id=row["operation_id"],
            identity=self.peer_identity,
            goal_id=run["goal_id"],
            operation_id=row["operation_id"],
            artifact_ids=frozenset({row["artifact_id"]}),
            started_at=row["started_at"],
            accept_by=row["accept_by"],
            input_due_by=row["input_due_by"],
            complete_by=row["complete_by"],
            expected_contract=step.get("selectedContractRef"),
            dispatch_guard=lambda connection: self._dispatch_guard(connection, opaque),
        )

    def _dispatch_guard(self, connection: Connection, opaque: PlanStepSession) -> None:
        """Deny fresh work without blocking reconciliation of previously sent requests."""
        if not self.enabled:
            raise ServiceFault("planner_disabled", 403)
        run = read_locked_row(
            connection,
            "SELECT * FROM control.plan_runs WHERE attempt_id=:id AND state='active'",
            {"id": opaque.attempt_id},
        )
        row = read_locked_row(
            connection,
            "SELECT * FROM control.plan_steps WHERE attempt_id=:id AND step_id=:step",
            {"id": opaque.attempt_id, "step": opaque.step_id},
        )
        if run is None or row is None or row["released"]:
            raise ServiceFault("plan_step_closed", 403)
        _, graph = self._body(connection, dict(run))
        self._approved(connection, dict(run), graph)
        outcomes, outputs, _ = self._outcomes(connection, dict(run), graph)
        outcomes.pop(opaque.step_id, None)
        if opaque.step_id not in graph.ready(outcomes):
            raise ServiceFault("plan_dependency_unverified", 409)
        # Revalidate retained input permission/content; staged data cannot be
        # substituted or outlive its original authority between prepare and send.
        goal = self._goal(connection, run["goal_id"])
        supplied = self._validate_scopes(connection, graph, opaque.step_id, goal, outputs)
        content = decode_body(OriginStore(self.store).load(connection, row["artifact_id"]).data)
        if content.get("inputDelivery") != {
            "mode": "inline",
            "input": bind_inputs(graph, opaque.step_id, supplied, outputs),
        }:
            raise ServiceFault("plan_input_mismatch", 403)

    def dispatch(self, session: PlanStepSession, requester: WorkRequester) -> dict[str, Any]:
        """Use current eligible discovery and all existing policy/disclosure/allocation fences."""
        if requester.store is not self.store or requester.context_authority != self.scope:
            raise ServiceFault("planning_authority_unavailable", 403)
        with self.store.pools.ordinary.begin() as connection:
            self.goals.lock(connection)
            self.scope(connection, session)
            self._dispatch_guard(connection, session)
            run = (
                connection.execute(
                    text("SELECT * FROM control.plan_runs WHERE attempt_id=:id"),
                    {"id": session.attempt_id},
                )
                .mappings()
                .one()
            )
            _, graph = self._body(connection, dict(run))
            step = next(step for step in graph.steps if step["stepId"] == session.step_id)
            artifact = connection.execute(
                text(
                    "SELECT artifact_id FROM control.plan_steps WHERE attempt_id=:id AND "
                    "step_id=:step"
                ),
                {"id": session.attempt_id, "step": session.step_id},
            ).scalar_one()
        return requester.start(session, artifact, step["capabilityName"])

    def check_subgoal(self, identity: AuthenticatedIdentity, goal: UUID, identifier: str) -> str:
        """Spend one subgoal evaluation; all approved checks must match permitted evidence.

        This establishes a dependency barrier only. It cannot change root goal
        satisfaction/lifecycle. Failed or interrupted checks remain unverified;
        retry/reassessment belongs to the next ticket's durable event controller.
        """
        if self.decisions is None:
            raise ServiceFault("goal_check_unavailable", 403)
        self._publish_check_retry(identity, goal, identifier)
        capture = self.goals.accounting
        check_facts: PlanCheckAccountingFacts | None = None
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            row = self._goal(connection, goal)
            run = self._run(connection, goal, "active")
            if run is None:
                raise ServiceFault("plan_unavailable", 404)
            _, graph = self._body(connection, run)
            self._approved(connection, run, graph)
            previous = connection.execute(
                text("""
                    SELECT state,input_sha256 FROM control.plan_checks
                    WHERE attempt_id=:id AND step_id=:step
                """),
                {"id": run["attempt_id"], "step": identifier},
            ).one_or_none()
            outcomes, outputs, _ = self._outcomes(connection, run, graph)
            if previous is not None:
                outcomes.pop(identifier, None)
            if identifier not in graph.ready(outcomes):
                raise ServiceFault("plan_dependency_unverified", 409)
            step = next(step for step in graph.steps if step["stepId"] == identifier)
            if step["kind"] != "subgoal":
                raise ServiceFault("invalid_request", 400)
            value = self._subgoal_input(connection, run, graph, identifier, outputs)
            input_digest = digest(value)
            if previous is not None:
                if previous.input_sha256 != input_digest:
                    raise ServiceFault("plan_dependency_unverified", 409)
                return str(previous.state)
            definition = self.policy.require_definition(
                connection, "goal_type", step["goalTypeRef"], pinned=True
            )
            invocation = uuid4()
            references = definition["satisfactionCheckRefs"]
            limits = self.policy.limits(connection, [row["inherited_limits"]])
            now = datetime.now(UTC)
            deadline = now + timedelta(seconds=limits["plannerSeconds"])
            goal_deadline = row["record"].get("deadline")
            if goal_deadline is not None:
                deadline = min(deadline, datetime.fromisoformat(goal_deadline))
            key = uuid5(run["attempt_id"], f"plan_check_begin:{digest(identifier)}")
            prepared = None
            if capture.active(connection):
                before = _plan_accounting_state(run, row)
                proposed = PlanCheckAccountingFacts(
                    stepSha256=digest(identifier),
                    invocationId=str(invocation),
                    checkCount=len(references),
                    checkRefsSha256=digest(references),
                    inputSha256=input_digest,
                    startedAt=timestamp(now),
                    completeBy=timestamp(deadline),
                    state="checking",
                )
                prepared = capture.prepare(
                    connection,
                    "plan_check_begin",
                    goal,
                    key,
                    before,
                    request_sha256=digest({"inputSha256": input_digest, "checks": references}),
                    proposal=before.model_copy(update={"check": proposed}),
                )
                if prepared is None or not isinstance(prepared.plan.proposal, PlanAccountingState):
                    raise ServiceFault("journal_capture_pending")
                first = prepared.plan.proposal
                check_facts = first.check
                if check_facts is None or (
                    check_facts.stepSha256 != proposed.stepSha256
                    or check_facts.inputSha256 != input_digest
                    or check_facts.checkCount != proposed.checkCount
                    or check_facts.checkRefsSha256 != proposed.checkRefsSha256
                    or check_facts.state != "checking"
                    or first != before.model_copy(update={"check": check_facts})
                ):
                    raise ServiceFault("journal_capture_pending")
                started = datetime.fromisoformat(check_facts.startedAt)
                deadline = datetime.fromisoformat(check_facts.completeBy)
                if (
                    deadline > started + timedelta(seconds=limits["plannerSeconds"])
                    or (
                        goal_deadline is not None
                        and deadline > datetime.fromisoformat(goal_deadline)
                    )
                    or datetime.now(UTC) >= deadline
                ):
                    raise ServiceFault("goal_check_unavailable", 403)
                invocation = UUID(check_facts.invocationId)
                check_invocations = check_facts.invocation_ids()
            else:
                check_invocations = [str(uuid4()) for _ in references]
            charge(connection, 4096, 0)
            connection.execute(
                text(
                    "INSERT INTO control.plan_checks VALUES "
                    "(:id,:step,:invocation,:sha,'checking',CAST(:checks AS jsonb))"
                ),
                {
                    "id": run["attempt_id"],
                    "step": identifier,
                    "invocation": invocation,
                    "checks": rfc8785.dumps(check_invocations).decode(),
                    "sha": input_digest,
                },
            )
            if prepared is not None:
                capture.save(connection, prepared, first)
            context = {"kind": "goal", "goalRef": row["record"]["goalRef"]}
        capture.publish(key)
        state = "matched"
        try:
            validate_instance(definition["inputSchema"], value["input"], subject=goal)
            for index, check in enumerate(references):
                if self.decisions.catalog.decision(check).registration["role"] != "goal_check":
                    raise ServiceFault("goal_check_unavailable", 403)
                result = self.decisions.execute(
                    UUID(check_invocations[index]), check, context, value, deadline
                )
                if (
                    result.state != "valid"
                    or not result.output
                    or result.output["outcome"] != "matched"
                ):
                    state = "unverified"
        except ServiceFault:
            state = "unverified"
        with self.store.pools.ordinary.begin() as connection:
            self._manage(connection, identity)
            self._approved(connection, run, graph)
            _, outputs, _ = self._outcomes(connection, run, graph)
            if datetime.now(UTC) >= deadline or digest(
                self._subgoal_input(connection, run, graph, identifier, outputs)
            ) != digest(value):
                state = "unverified"
            key = uuid5(invocation, "plan_check_complete")
            terminal = None
            completion = None
            if check_facts is not None:
                row = self.goals.load(connection, goal)
                before = _plan_accounting_state(run, row).model_copy(update={"check": check_facts})
                terminal = capture.prepare(
                    connection,
                    "plan_check_complete",
                    goal,
                    key,
                    before,
                    mandatory=state == "unverified",
                )
                if datetime.now(UTC) >= deadline:
                    state = "unverified"
                after = check_facts.model_copy(update={"state": state})
                completion = before.model_copy(update={"check": after})
            updated = connection.execute(
                text("""
                    UPDATE control.plan_checks SET state=:state
                    WHERE invocation_id=:invocation AND state='checking'
                """),
                {"invocation": invocation, "state": state},
            )
            if not updated.rowcount:
                raise ServiceFault("plan_dependency_unverified", 409)
            if completion is not None:
                capture.save(connection, terminal, completion)
        capture.publish(key)
        return state

    def _publish_check_retry(
        self, identity: AuthenticatedIdentity, goal: UUID, identifier: str
    ) -> None:
        """Publish only this spent check; its original decision workers never repeat."""
        capture = self.goals.accounting
        with self.store.pools.ordinary.begin() as connection:
            if not capture.active(connection):
                return
            self._manage(connection, identity)
            run = self._run(connection, goal, "active")
            if run is None:
                return
            invocation = connection.execute(
                text("""
                    SELECT invocation_id FROM control.plan_checks
                    WHERE attempt_id=:id AND step_id=:step
                """),
                {"id": run["attempt_id"], "step": identifier},
            ).scalar_one_or_none()
        if invocation is not None:
            capture.publish(uuid5(run["attempt_id"], f"plan_check_begin:{digest(identifier)}"))
            capture.publish(uuid5(invocation, "plan_check_complete"))

    def _subgoal_input(
        self,
        connection: Connection,
        run: dict[str, Any],
        graph: ExpandedPlan,
        name: str,
        outputs: dict[str, Any],
    ) -> dict[str, Any]:
        row = self._goal(connection, run["goal_id"])
        return bounded_model(
            {
                "input": bind_inputs(graph, name, self._input(connection, row), outputs),
                "steps": {
                    child: outputs[child]
                    for child, parent in graph.parents.items()
                    if parent == name and child in outputs
                },
            }
        )

    def _validate_scopes(
        self,
        connection: Connection,
        graph: ExpandedPlan,
        identifier: str,
        goal: dict[str, Any],
        outputs: dict[str, Any],
    ) -> Any:
        """Validate root and every enclosing subgoal input, then return the root input."""
        by_id = {step["stepId"]: step for step in graph.steps}
        value = self._input(connection, goal)
        definition = self.policy.require_definition(
            connection, "goal_type", goal["record"]["goalTypeRef"], pinned=True
        )
        # Each guard asks again. The same bytes of the same goal need no new helper.
        validate_instance(definition["inputSchema"], value, subject=goal["goal_id"])
        while identifier in graph.parents:
            identifier = graph.parents[identifier]
            parent = by_id[identifier]
            definition = self.policy.require_definition(
                connection, "goal_type", parent["goalTypeRef"], pinned=True
            )
            validate_instance(
                definition["inputSchema"],
                bind_inputs(graph, identifier, value, outputs),
                subject=goal["goal_id"],
            )
        return value

    @staticmethod
    def _release_step(connection: Connection, attempt: UUID, identifier: str) -> None:
        """Release only admission capacity; the operation and its cumulative charges remain."""
        connection.execute(
            text(
                "UPDATE control.plan_steps SET released=true WHERE operation_id=("
                "SELECT operation_id FROM control.plan_steps "
                "WHERE attempt_id=:id AND step_id=:step)"
            ),
            {"id": attempt, "step": identifier},
        )

    def abandon_step(self, identity: AuthenticatedIdentity, session: PlanStepSession) -> None:
        """Close never-sent work under its dispatch fence; unknown sends cannot be abandoned."""
        capture = self.goals.accounting
        observed_release: UUID | None = None
        with self.store.pools.control.begin() as connection:
            self._manage(connection, identity)
            run = (
                connection.execute(
                    text("SELECT * FROM control.plan_runs WHERE attempt_id=:id"),
                    {"id": session.attempt_id},
                )
                .mappings()
                .one_or_none()
            )
            if run is None:
                raise ServiceFault("not_found", 404)
            step = (
                connection.execute(
                    text("SELECT * FROM control.plan_steps WHERE attempt_id=:id AND step_id=:step"),
                    {"id": session.attempt_id, "step": session.step_id},
                )
                .mappings()
                .one_or_none()
            )
            if step is None:
                raise ServiceFault("not_found", 404)
            operation, goal = step["operation_id"], run["goal_id"]
            key = uuid5(operation, "plan_step_abandon")
            captured = capture.active(connection)
            if step["released"] and captured:
                observed_release = uuid5(operation, "plan_step_release")
                # A revised plan keeps the original operation and preparation.
                missing_release = connection.execute(
                    text("""
                        SELECT EXISTS(SELECT 1 FROM control.recovery_accounting_changes
                            WHERE family='goals' AND subject=:goal
                            AND capsule #>> '{plan,operation}'='plan_step_prepare'
                            AND capsule #>> '{after,step,operationId}'=:operation)
                        AND NOT EXISTS(SELECT 1 FROM control.recovery_accounting_changes
                            WHERE change_id IN (:abandoned,:observed))
                    """),
                    {
                        "goal": goal,
                        "operation": str(operation),
                        "abandoned": key,
                        "observed": observed_release,
                    },
                ).scalar_one()
                if missing_release:
                    raise ServiceFault("journal_capture_pending")
            else:
                search = connection.execute(
                    text(
                        "SELECT record FROM control.work_searches WHERE goal_id=:goal AND "
                        "operation_id=:operation"
                    ),
                    {"goal": goal, "operation": operation},
                ).scalar_one_or_none()
                row = self.goals.load(connection, goal)
                # No work of an ended goal can start again. Its requests are closed when
                # the original allocation of each one is released.
                ended = row["record"]["lifecycle"] in TERMINAL_GOALS and (
                    self.evidence is None
                    or self.evidence(connection, goal, session.step_id) is None
                )
                if (
                    search is not None
                    and not ended
                    and (search.get("state") != "unfulfilled" or "taskRef" in search)
                ) or not self._no_unknown_attempts(connection, goal, operation):
                    raise ServiceFault("execution_uncertain", 409)
                before = (
                    _plan_accounting_state(
                        dict(run),
                        row,
                        _step_accounting_facts(session.step_id, dict(step), released=False),
                    )
                    if captured
                    else None
                )
                prepared = capture.prepare(connection, "plan_step_abandon", goal, key, before)
                self._release_step(connection, session.attempt_id, session.step_id)
                if prepared is not None:
                    capture.save(
                        connection,
                        prepared,
                        _plan_accounting_state(
                            dict(run),
                            row,
                            _step_accounting_facts(session.step_id, dict(step), released=True),
                        ),
                    )
        capture.publish(key)
        # Readiness can release the same held operation before this exact retry.
        # A legacy release has neither relay; a captured one must publish its own pair.
        if observed_release is not None:
            capture.publish(observed_release)

    def _no_unknown_attempts(
        self, connection: Connection, goal: UUID, operation: UUID, *, current: str | None = None
    ) -> bool:
        """Retain older accepted/uncertain execution despite a declined replacement."""
        from mycelial.services.recovery_allocation_observation import goal_observation_pending

        # A local reservation release remains uncertain until its independent
        # terminal exists. Return a conservative fact rather than raising: callers
        # may be committing required goal expiry while retaining occupied steps.
        if goal_observation_pending(self.store, connection, goal):
            return False
        attempts = connection.execute(
            text(
                "SELECT action_id,request_id,record FROM control.work_attempts WHERE "
                "goal_id=:goal AND operation_id=:operation"
            ),
            {"goal": goal, "operation": operation},
        ).mappings()
        for attempt in attempts:
            if (
                str(attempt["action_id"]) == current
                or attempt["record"].get("state") == "declined"
                or "claimId" not in attempt["record"]
            ):
                continue
            held = read_locked_value(
                connection,
                "SELECT reservation_held FROM control.request_allocations WHERE "
                "goal_id=:goal AND record->'binding'->>'requestId'=:request",
                {"goal": goal, "request": str(attempt["request_id"])},
            )
            if held is not False:
                return False
        return True
