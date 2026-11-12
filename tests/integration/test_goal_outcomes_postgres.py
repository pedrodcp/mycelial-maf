"""Qualify root outcomes through trusted checks and owner-visible durable records."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.policy import definition_reference
from mycelial.services.goals import GoalStore
from mycelial.services.origins import OriginStore
from mycelial.services.pagination import PageQuery
from mycelial.services.planning import PlanningStore
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerCatalog
from tests.integration.retention_fixtures import RegisteredValues
from tests.integration.test_planning_postgres import condition_window as _condition_window
from tests.integration.test_policy_postgres import Environment
from tests.integration.test_policy_postgres import environment as _environment
from tests.test_decisions import installed

environment = _environment
condition_window = _condition_window
pytestmark = [
    pytest.mark.acceptance("A10", "A26", "A27", "A28", "A32", "A33", "A34", "A35", "A50", "A51"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_OUTCOMES_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/Keycloak goal-outcome qualification",
    ),
]


@pytest.fixture(autouse=True)
def close_goals(environment: Environment, condition_window: Any) -> Iterator[None]:
    """Retain production pursuit limits while isolating these independent cases."""
    yield
    goals = GoalStore(environment.store.store)
    for row in goals.goals(environment.identity, PageQuery())["items"]:
        if row["lifecycle"] in {"active", "blocked", "suspended"}:
            goals.change(
                environment.identity,
                UUID(row["goalRef"]["goalId"]),
                rfc8785.dumps(
                    dict(
                        commandId=str(uuid4()),
                        goalId=row["goalRef"]["goalId"],
                        command="cancel",
                        expectedRevision=row["revision"],
                    )
                ),
            )


def ensure_retention_owner(e: Environment) -> None:
    """Provision this synthetic owner's actual ingestion role and policy explicitly."""
    from tests.integration.test_policy_postgres import activate, policy

    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:artifact:manage') "
                "WHERE principal_id=:id AND NOT ('owner:artifact:manage'=ANY(scopes))"
            ),
            {"id": e.identity.principal_id},
        )
        active = connection.execute(
            text("SELECT 1 FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one_or_none()
    if active is None:
        activate(e, policy(e))


@pytest.fixture(scope="module")
def goal_values(environment: Environment) -> RegisteredValues:
    """Pre-register finite snapshots before any callback holds the authority lock."""
    ensure_retention_owner(environment)
    return RegisteredValues(
        OriginStore(environment.store.store),
        environment.identity,
        (
            {"observed": True},
            {"ready": False},
            {"ready": True},
            {"providerCompleted": True},
            {"version": 0},
            {"version": 1},
        ),
    )


def prepare(
    e: Environment,
    expression: str = "{'outcome': 'matched', 'reasonCode': 'ok'}",
    *,
    kind: str = "finite",
    failure_expression: str | None = None,
    deadline_seconds: float | None = None,
) -> tuple[UUID, PlanningStore, dict[str, Any]]:
    ensure_retention_owner(e)
    handler = installed(e.fixture.directory, "goal_check", expression)
    registration = handler.registration
    registration["handlerRef"]["name"] += uuid4().hex
    registration["handlerRef"] = definition_reference(registration)
    e.client.register("custom_handler", registration, command_id=uuid4())
    e.client.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    failure_handler = None
    if failure_expression is not None:
        failure_handler = installed(e.fixture.directory, "goal_check", failure_expression)
        failure_registration = failure_handler.registration
        failure_registration["handlerRef"]["name"] += uuid4().hex
        failure_registration["handlerRef"] = definition_reference(failure_registration)
        e.client.register("custom_handler", failure_registration, command_id=uuid4())
        e.client.change("custom_handler", failure_registration["handlerRef"], 0, command_id=uuid4())
    definition: dict[str, Any] = dict(
        definitionRef=dict(name="outcome-" + uuid4().hex, version="1", sha256="0" * 64),
        kind=kind,
        inputSchema={"type": "object"},
        satisfactionCheckRefs=[registration["handlerRef"]],
    )
    if failure_handler:
        definition["terminalFailureCheckRefs"] = [failure_handler.registration["handlerRef"]]
    definition["definitionRef"] = definition_reference(definition)
    e.client.register("goal_type", definition, command_id=uuid4())
    e.client.change("goal_type", definition["definitionRef"], 0, command_id=uuid4())
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:goal:manage') WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
    goals = GoalStore(e.store.store)
    identifier = uuid4()
    submission: dict[str, Any] = dict(
        commandId=str(uuid4()), goalId=str(identifier), goalTypeRef=definition["definitionRef"]
    )
    if deadline_seconds is not None:
        submission["deadline"] = (
            (datetime.now(UTC) + timedelta(seconds=deadline_seconds))
            .isoformat()
            .replace("+00:00", "Z")
        )
    goals.submit(e.identity, rfc8785.dumps(submission))
    catalog = WorkerCatalog(None)
    catalog.decisions[registration["handlerRef"]["sha256"]] = handler
    if failure_handler:
        catalog.decisions[failure_handler.registration["handlerRef"]["sha256"]] = failure_handler
    return identifier, PlanningStore(goals, catalog=catalog), definition


def test_missing_evidence_blocks_and_never_claims_achievement(environment: Environment) -> None:
    from mycelial.services.goal_outcomes import GoalOutcomeStore

    e = environment
    identifier, planner, _ = prepare(e)
    outcomes = GoalOutcomeStore(planner)
    result = outcomes.evaluate(e.identity, identifier)
    assert result["lifecycle"] == "blocked"
    assert result["satisfaction"]["state"] == "unknown"
    assert "goal_evidence_missing" in result["blockers"]
    assert result["workBudget"]["revisionsUsed"] == 0


def test_declared_check_confirms_finite_achievement_without_spending_work(
    environment: Environment,
    goal_values: RegisteredValues,
) -> None:
    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore

    e = environment
    identifier, planner, _ = prepare(e)
    evidence = GoalEvidence(
        {"observed": True},
        (goal_values.reference({"observed": True}),),
        datetime.now(UTC) + timedelta(minutes=2),
        False,
    )
    outcomes = GoalOutcomeStore(planner, evidence=lambda *_: evidence)
    result = outcomes.evaluate(e.identity, identifier)
    assert result["lifecycle"] == "achieved"
    assert result["satisfaction"]["state"] == "satisfied"
    assert result["workBudget"]["requestsUsed"] == 0
    assert result["workBudget"]["revisionsUsed"] == 0
    assert outcomes.evaluate(e.identity, identifier) == result


def command(e: Environment, planner: PlanningStore, identifier: UUID, operation: str) -> None:
    row = planner.goals.read(e.identity, identifier)
    planner.goals.change(
        e.identity,
        identifier,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(identifier),
                expectedRevision=row["revision"],
                command=operation,
            )
        ),
    )


def test_rejection_is_retained_without_refreshing_its_check_time(
    environment: Environment,
    goal_values: RegisteredValues,
) -> None:
    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore

    e = environment
    identifier, planner, _ = prepare(e, "{'outcome': 'not_matched', 'reasonCode': 'no'}")
    facts = GoalEvidence(
        {"ready": False},
        (goal_values.reference({"ready": False}),),
        datetime.now(UTC) + timedelta(minutes=2),
        False,
    )
    first = GoalOutcomeStore(planner, evidence=lambda *_: facts).evaluate(e.identity, identifier)
    assert first["lifecycle"] == "blocked"
    assert first["satisfaction"]["state"] == "unsatisfied"
    restarted = GoalOutcomeStore(planner, evidence=lambda *_: facts)
    assert restarted.evaluate(e.identity, identifier) == first


def test_changed_current_evidence_clears_a_blocker_but_cannot_resume_suspension(
    environment: Environment,
    goal_values: RegisteredValues,
) -> None:
    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore

    e = environment
    identifier, planner, _ = prepare(e, "{'outcome': 'not_matched', 'reasonCode': 'needs_work'}")
    facts = {"ready": False}
    progress = False
    expires = datetime.now(UTC) + timedelta(minutes=2)
    outcomes = GoalOutcomeStore(
        planner,
        evidence=lambda *_: GoalEvidence(
            dict(facts), (goal_values.reference(dict(facts)),), expires, progress
        ),
    )
    assert outcomes.evaluate(e.identity, identifier)["lifecycle"] == "blocked"
    progress = True
    assert outcomes.evaluate(e.identity, identifier)["lifecycle"] == "active"
    command(e, planner, identifier, "suspend")
    facts["ready"] = True
    result = outcomes.evaluate(e.identity, identifier)
    assert result["lifecycle"] == "suspended"
    assert result["satisfaction"]["state"] == "unsatisfied"
    assert result["workBudget"]["requestsUsed"] == 0


@pytest.mark.parametrize("kind,expected", [("finite", "achieved"), ("standing", "suspended")])
def test_satisfaction_during_suspension_never_resumes_dispatch(
    environment: Environment,
    kind: str,
    expected: str,
) -> None:
    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore

    e = environment
    identifier, planner, _ = prepare(e, kind=kind)
    command(e, planner, identifier, "suspend")
    facts = GoalEvidence({}, (), datetime.now(UTC) + timedelta(minutes=2), False)
    result = GoalOutcomeStore(planner, evidence=lambda *_: facts).evaluate(e.identity, identifier)
    assert result["lifecycle"] == expected
    assert result["satisfaction"]["state"] == "satisfied"
    with pytest.raises(ServiceFault, match="goal_stopped"):
        planner.begin(e.identity, identifier)


@pytest.mark.parametrize("conflict", [False, True])
def test_declared_terminal_failure_is_independent_of_satisfaction(
    environment: Environment,
    conflict: bool,
) -> None:
    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore

    e = environment
    sat = "matched" if conflict else "not_matched"
    identifier, planner, _ = prepare(
        e,
        "{'outcome': '" + sat + "', 'reasonCode': 'criteria'}",
        failure_expression="{'outcome': 'matched', 'reasonCode': 'terminal'}",
    )
    facts = GoalEvidence({}, (), datetime.now(UTC) + timedelta(minutes=2), False)
    result = GoalOutcomeStore(planner, evidence=lambda *_: facts).evaluate(e.identity, identifier)
    assert result["lifecycle"] == "failed"
    assert result["outcomeReason"] == "terminal_failure_criteria"
    assert result["satisfaction"]["state"] == ("satisfied" if conflict else "unsatisfied")


@pytest.mark.parametrize("stopped", ["cancelled", "expired"])
def test_late_evidence_never_reopens_a_terminal_goal(
    environment: Environment, stopped: str
) -> None:
    import time

    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore

    e = environment
    identifier, planner, _ = prepare(e, deadline_seconds=0.25 if stopped == "expired" else None)
    if stopped == "cancelled":
        command(e, planner, identifier, "cancel")
    else:
        time.sleep(0.3)
    facts = GoalEvidence({}, (), datetime.now(UTC) + timedelta(minutes=2), False)
    result = GoalOutcomeStore(planner, evidence=lambda *_: facts).evaluate(e.identity, identifier)
    assert result["lifecycle"] == stopped
    assert result["satisfaction"]["state"] == "unknown"
    assert planner.goals.read(e.identity, identifier) == result


def test_event_controller_checks_criteria_before_attempting_another_plan(
    environment: Environment,
) -> None:
    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore
    from mycelial.services.reassessment import GoalController

    e = environment
    identifier, planner, _ = prepare(e)
    facts = GoalEvidence({}, (), datetime.now(UTC) + timedelta(minutes=2), False)
    outcomes = GoalOutcomeStore(planner, evidence=lambda *_: facts)
    controller = GoalController(planner, e.identity, outcomes=outcomes)
    controller.wake(identifier)
    assert controller.tick(identifier)
    result = planner.goals.read(e.identity, identifier)
    assert result["lifecycle"] == "achieved"
    assert result["workBudget"]["revisionsUsed"] == 0
    assert not controller.tick(identifier)


def test_revoked_check_cannot_be_replaced_by_provider_completion(
    environment: Environment,
    goal_values: RegisteredValues,
) -> None:
    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore

    e = environment
    identifier, planner, definition = prepare(e)
    e.client.change(
        "custom_handler",
        definition["satisfactionCheckRefs"][0],
        1,
        command="revoke",
        command_id=uuid4(),
    )
    facts = GoalEvidence(
        {"providerCompleted": True},
        (goal_values.reference({"providerCompleted": True}),),
        datetime.now(UTC) + timedelta(minutes=2),
        False,
    )
    result = GoalOutcomeStore(planner, evidence=lambda *_: facts).evaluate(e.identity, identifier)
    assert result["lifecycle"] == "blocked"
    assert result["satisfaction"]["state"] == "unknown"


@pytest.mark.parametrize("change", ["cancel", "suspend", "evidence", "deadline"])
def test_check_commit_is_fenced_against_owner_commands_evidence_and_deadline(
    environment: Environment,
    change: str,
    goal_values: RegisteredValues,
) -> None:
    import time
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore
    from mycelial.services.worker_catalog import WorkerHandler

    class PausingCatalog(WorkerCatalog):
        """Expose the installed check-selection seam for a deterministic interleaving."""

        def __init__(self, previous: WorkerCatalog) -> None:
            super().__init__(None)
            self.decisions = dict(previous.decisions)
            self.entered, self.proceed = Event(), Event()
            self.armed = True

        def decision(self, reference: dict[str, Any]) -> WorkerHandler:
            handler = super().decision(reference)
            if self.armed:
                self.armed = False
                self.entered.set()
                if not self.proceed.wait(5):
                    raise ServiceFault("synthetic_timeout")
            return handler

    e = environment
    identifier, original, _ = prepare(e, deadline_seconds=1 if change == "deadline" else None)
    assert original.decisions is not None
    catalog = PausingCatalog(original.decisions.catalog)
    planner = PlanningStore(original.goals, catalog=catalog)
    current = {"version": 0}
    expires = datetime.now(UTC) + timedelta(minutes=2)
    outcomes = GoalOutcomeStore(
        planner,
        evidence=lambda *_: GoalEvidence(
            dict(current), (goal_values.reference(dict(current)),), expires, False
        ),
    )
    with ThreadPoolExecutor(max_workers=1) as pool:
        checking = pool.submit(outcomes.evaluate, e.identity, identifier)
        assert catalog.entered.wait(5)
        try:
            if change in {"cancel", "suspend"}:
                command(e, planner, identifier, change)
            elif change == "evidence":
                current["version"] = 1
            else:
                time.sleep(1.05)
        finally:
            catalog.proceed.set()
        result = checking.result(timeout=15)
    expected = {
        "cancel": "cancelled",
        "suspend": "suspended",
        "deadline": "expired",
        "evidence": "blocked",
    }
    assert result["lifecycle"] == expected[change]
    assert result["satisfaction"]["state"] == "unknown"
    if change == "evidence":
        assert (
            GoalOutcomeStore(
                planner,
                evidence=lambda *_: GoalEvidence(
                    dict(current), (goal_values.reference(dict(current)),), expires, False
                ),
            ).evaluate(e.identity, identifier)["lifecycle"]
            == "achieved"
        )
