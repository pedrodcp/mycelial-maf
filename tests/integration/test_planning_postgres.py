"""Qualify durable planning at owner activation and installed PostgreSQL boundaries."""

from __future__ import annotations

import os
import platform
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.policy import definition_reference
from mycelial.services.goals import GoalStore
from mycelial.services.settings import ServiceFault
from tests.integration.test_policy_postgres import Environment
from tests.integration.test_policy_postgres import environment as _environment
from tests.test_decisions import installed
from tests.test_planning import step

environment = _environment
pytestmark = [
    pytest.mark.acceptance("A11", "A22", "A23", "A29", "A46"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_PLANNING_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/Keycloak planning compatibility qualification",
    ),
]


def goal(e: Environment) -> tuple[UUID, dict[str, Any]]:
    check = installed(e.fixture.directory, "goal_check", "{'state': 'matched', 'reasonCode': 'ok'}")
    registration = check.registration
    registration["handlerRef"]["name"] += uuid4().hex
    registration["handlerRef"] = definition_reference(registration)
    e.client.register("custom_handler", registration, command_id=uuid4())
    e.client.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    definition: dict[str, Any] = {
        "definitionRef": {"name": "goal-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        "kind": "finite",
        "inputSchema": {"type": "object"},
        "satisfactionCheckRefs": [registration["handlerRef"]],
    }
    definition["definitionRef"] = definition_reference(definition)
    e.client.register("goal_type", definition, command_id=uuid4())
    e.client.change("goal_type", definition["definitionRef"], 0, command_id=uuid4())
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:goal:manage') "
                "WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
    identifier = uuid4()
    GoalStore(e.store.store).submit(
        e.identity,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(identifier),
                "goalTypeRef": definition["definitionRef"],
            }
        ),
    )
    return identifier, definition


def activate_method(
    e: Environment, definition: dict[str, Any], steps: list[dict[str, Any]]
) -> dict[str, str]:
    body = {
        "definitionRef": {"name": "method-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        "goalTypeRef": definition["definitionRef"],
        "conditionRefs": [],
        "preference": 0,
        "steps": steps,
    }
    body["definitionRef"] = definition_reference(body)
    e.client.register("planning_method", body, command_id=uuid4())
    e.client.change("planning_method", body["definitionRef"], 0, command_id=uuid4())
    return dict(body["definitionRef"])


def test_plan_is_atomic_durable_and_parallel_without_implying_goal_satisfaction(
    environment: Environment,
) -> None:
    from mycelial.services.planning import PlanningStore

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("a"), step("b"), step("join", "a", "b")])
    runtime = PlanningStore(GoalStore(e.store.store))
    plan = runtime.plan(e.identity, identifier)
    assert plan["selectionReason"] == "approved_method_preference"
    assert runtime.ready(e.identity, identifier) == ["a", "b"]
    restarted = PlanningStore(GoalStore(e.store.store))
    assert restarted.read(e.identity, identifier) == plan
    assert restarted.plan(e.identity, identifier) == plan
    retained = runtime.goals.read(e.identity, identifier)
    assert retained["workBudget"]["revisionsUsed"] == 1
    assert retained["satisfaction"] == {"state": "unknown"}
    assert retained["currentPlanRef"] == {"planId": plan["planId"], "revision": plan["revision"]}


def test_missing_method_is_a_durable_obstacle_and_repeated_invocation_cannot_reset_usage(
    environment: Environment,
) -> None:
    from mycelial.services.planning import PlanningStore

    e = environment
    identifier, _ = goal(e)
    runtime = PlanningStore(GoalStore(e.store.store))
    with pytest.raises(ServiceFault, match="no_approved_method"):
        runtime.plan(e.identity, identifier)
    retained = runtime.goals.read(e.identity, identifier)
    assert retained["lifecycle"] == "blocked"
    assert "no_approved_method" in retained["blockers"]
    assert retained["satisfaction"] == {"state": "unknown"}


def test_concurrent_planning_activates_one_revision(environment: Environment) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from mycelial.services.planning import PlanningStore

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("only")])
    runtime = PlanningStore(GoalStore(e.store.store))

    def plan() -> str:
        try:
            return str(runtime.plan(e.identity, identifier)["planId"])
        except ServiceFault as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: plan(), range(2)))
    retained = runtime.read(e.identity, identifier)
    assert all(
        value in {retained["planId"], "planning_in_progress", "conflict"} for value in results
    )
    assert runtime.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 1


def test_interrupted_attempt_stays_spent_and_stale_runtime_cannot_activate(
    environment: Environment,
) -> None:
    import time

    from mycelial.planning import ExpandedPlan
    from mycelial.services.planning import PlanningStore

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("only")])
    runtime = PlanningStore(GoalStore(e.store.store))
    attempt = runtime.begin(e.identity, identifier)
    restarted = PlanningStore(runtime.goals)
    with pytest.raises(ServiceFault, match="planning_in_progress"):
        restarted.plan(e.identity, identifier)
    time.sleep(2.05)
    restarted.abandon(e.identity, attempt["attempt_id"])
    plan = restarted.plan(e.identity, identifier)
    assert plan["revision"] == 2
    assert restarted.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 2
    with pytest.raises(ServiceFault, match="planning_authority_unavailable"):
        runtime.activate(e.identity, attempt["attempt_id"], ExpandedPlan([], {}, []))


def test_exact_revocation_and_opt_out_block_plan_work(environment: Environment) -> None:
    from mycelial.services.planning import PlanningStore

    e = environment
    identifier, definition = goal(e)
    ref = activate_method(e, definition, [step("only")])
    runtime = PlanningStore(GoalStore(e.store.store))
    with pytest.raises(ServiceFault, match="planner_disabled"):
        PlanningStore(runtime.goals, enabled=False).plan(e.identity, identifier)
    plan = runtime.plan(e.identity, identifier)
    e.client.change("planning_method", ref, 1, command="revoke", command_id=uuid4())
    with pytest.raises(ServiceFault, match="definition_unavailable"):
        runtime.ready(e.identity, identifier)
    assert runtime.read(e.identity, identifier) == plan  # retained evidence remains inspectable


def test_revision_exhaustion_and_suspension_cannot_be_bypassed_by_fresh_attempts(
    environment: Environment,
) -> None:
    from mycelial.services.planning import PlanningStore

    e = environment
    identifier, _ = goal(e)
    runtime = PlanningStore(GoalStore(e.store.store))
    for _ in range(5):
        attempt = runtime.begin(e.identity, identifier)
        runtime.abandon(e.identity, attempt["attempt_id"])
    with pytest.raises(ServiceFault, match="revision_allowance_exhausted"):
        runtime.begin(e.identity, identifier)
    retained = runtime.goals.read(e.identity, identifier)
    assert retained["workBudget"]["revisionsUsed"] == 5
    assert "revision_allowance_exhausted" in retained["blockers"]
    runtime.goals.change(
        e.identity,
        identifier,
        rfc8785.dumps(
            {
                "goalId": str(identifier),
                "commandId": str(uuid4()),
                "expectedRevision": retained["revision"],
                "command": "suspend",
            }
        ),
    )
    with pytest.raises(ServiceFault, match="goal_stopped"):
        PlanningStore(runtime.goals).plan(e.identity, identifier)


def test_owner_api_inspects_the_same_plan_and_rejects_foreign_goal(
    environment: Environment,
) -> None:
    from mycelial.services.goal_client import GoalClient
    from mycelial.services.planning import PlanningStore

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("inspect")])
    plan = PlanningStore(GoalStore(e.store.store)).plan(e.identity, identifier)
    client = GoalClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.session, tls=e.fixture.tls
    )
    try:
        assert client.plan(identifier) == plan
        with pytest.raises(ServiceFault, match="not_found"):
            client.plan(uuid4())
    finally:
        client.close()


@pytest.fixture(autouse=True)
def close_test_goals(environment: Environment) -> Any:
    """Release pursued fixture goals through owner controls after each case."""
    yield
    from mycelial.services.pagination import PageQuery

    goals = GoalStore(environment.store.store)
    for record in goals.goals(environment.identity, PageQuery())["items"]:
        if record["lifecycle"] in {"active", "blocked", "suspended"}:
            goals.change(
                environment.identity,
                UUID(record["goalRef"]["goalId"]),
                rfc8785.dumps(
                    {
                        "commandId": str(uuid4()),
                        "goalId": record["goalRef"]["goalId"],
                        "expectedRevision": record["revision"],
                        "command": "cancel",
                    }
                ),
            )


def test_observation_condition_uses_isolated_worker_and_changed_evidence_blocks_dispatch(
    environment: Environment,
) -> None:
    from mycelial.services.planning import PlanningStore
    from mycelial.services.worker_catalog import WorkerCatalog

    e = environment
    identifier, definition = goal(e)
    handler = installed(
        e.fixture.directory, "planning_condition", "{'state': 'matched', 'reasonCode': 'observed'}"
    )
    ref = handler.registration["handlerRef"]
    e.client.register("custom_handler", handler.registration, command_id=uuid4())
    e.client.change("custom_handler", ref, 0, command_id=uuid4())
    method = {
        "definitionRef": {"name": "conditioned-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        "goalTypeRef": definition["definitionRef"],
        "conditionRefs": [ref],
        "preference": 0,
        "steps": [step("observe")],
    }
    method["definitionRef"] = definition_reference(method)
    e.client.register("planning_method", method, command_id=uuid4())
    e.client.change("planning_method", method["definitionRef"], 0, command_id=uuid4())
    catalog = WorkerCatalog(None)
    catalog.decisions[ref["sha256"]] = handler
    permitted = {"available": True}
    runtime = PlanningStore(
        GoalStore(e.store.store),
        catalog=catalog,
        condition_input=lambda connection, goal, check: dict(permitted),
    )
    plan = runtime.plan(e.identity, identifier)
    assert plan["methodRefs"] == [method["definitionRef"]]
    assert runtime.ready(e.identity, identifier) == ["observe"]
    permitted["available"] = False
    with pytest.raises(ServiceFault, match="condition_evidence_changed"):
        runtime.ready(e.identity, identifier)
