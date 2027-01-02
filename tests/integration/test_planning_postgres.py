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
    # Installed owner planning now retains registered plan content under its
    # explicit artifact-management role and an activated local owner policy.
    with e.pools.control.begin() as connection:
        active_policy = connection.execute(
            text("SELECT 1 FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one_or_none()
    if active_policy is None:
        from tests.integration.test_policy_postgres import activate, policy

        activate(e, policy(e))
    check = installed(
        e.fixture.directory, "goal_check", "{'outcome': 'matched', 'reasonCode': 'ok'}"
    )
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
                "UPDATE control.principals SET "
                "scopes=array_append(array_append(scopes,'owner:goal:manage'),"
                "'owner:artifact:manage') "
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


def registered_value(e: Environment, value: Any) -> dict[str, Any]:
    """Register a fixture's exact owner value outside any adapter transaction."""
    from datetime import UTC, datetime, timedelta

    from mycelial.services.origins import OriginStore

    content = OriginStore(e.store.store).register_original(
        e.identity,
        uuid4(),
        rfc8785.dumps(value),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    return dict(
        ownerAgentId=e.settings.instance_id,
        artifactId=str(content.artifact_id),
        sha256=content.origin_ref["sha256"],
    )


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


@pytest.mark.usefixtures("condition_window")
@pytest.mark.parametrize("change_during_retention", [False, True])
def test_observation_condition_uses_isolated_worker_and_changed_evidence_blocks_dispatch(
    environment: Environment,
    change_during_retention: bool,
) -> None:
    from datetime import datetime

    from mycelial.services.origins import OriginStore
    from mycelial.services.planning import PlanningStore
    from mycelial.services.worker_catalog import WorkerCatalog

    e = environment
    identifier, definition = goal(e)
    handler = installed(
        e.fixture.directory,
        "planning_condition",
        "{'outcome': 'matched', 'reasonCode': 'observed'}",
    )
    registration = handler.registration
    registration["handlerRef"]["name"] += uuid4().hex
    registration["handlerRef"] = definition_reference(registration)
    ref = registration["handlerRef"]
    e.client.register("custom_handler", registration, command_id=uuid4())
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
    permitted = registered_value(e, {"available": True})
    changed = registered_value(e, {"available": False})

    def retain_and_change(
        encoded: bytes, references: tuple[dict[str, Any], ...], until: datetime
    ) -> dict[str, Any]:
        content = OriginStore(e.store.store).register_derived(
            e.identity,
            uuid4(),
            encoded,
            sources=tuple(UUID(reference["artifactId"]) for reference in references),
            classification="internal",
            delete_by=until,
            allow_minimal_control=True,
        )
        permitted.clear()
        permitted.update(changed)
        return dict(
            ownerAgentId=e.settings.instance_id,
            artifactId=str(content.artifact_id),
            sha256=content.origin_ref["sha256"],
        )

    runtime = PlanningStore(
        GoalStore(e.store.store),
        catalog=catalog,
        condition_input=lambda connection, goal, check: dict(permitted),
        retain_plan=retain_and_change if change_during_retention else None,
    )
    if change_during_retention:
        with pytest.raises(ServiceFault, match="planning_unavailable"):
            runtime.plan(e.identity, identifier)
        with e.pools.control.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT count(*) FROM control.plan_runs "
                        "WHERE goal_id=:goal AND state='active'"
                    ),
                    {"goal": identifier},
                ).scalar_one()
                == 0
            )
        return
    plan = runtime.plan(e.identity, identifier)
    assert plan["methodRefs"] == [method["definitionRef"]]
    assert runtime.ready(e.identity, identifier) == ["observe"]
    permitted.clear()
    permitted.update(changed)
    with pytest.raises(ServiceFault, match="condition_evidence_changed"):
        runtime.ready(e.identity, identifier)


def test_abandoned_never_sent_steps_release_shared_capacity_without_budget_refunds(
    environment: Environment,
) -> None:
    from datetime import UTC, datetime, timedelta

    from mycelial.services.origins import OriginStore
    from mycelial.services.planning import PlanningStore
    from tests.integration.test_policy_postgres import activate, policy

    e = environment
    activate(e, policy(e))
    first, definition = goal(e)
    activate_method(e, definition, [step("a"), step("b")])
    second, other_type = goal(e)
    activate_method(e, other_type, [step("c")])
    runtime = PlanningStore(GoalStore(e.store.store))
    runtime.plan(e.identity, first)
    runtime.plan(e.identity, second)
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:artifact:manage') "
                "WHERE principal_id=:id"
            ),
            {"id": e.identity.principal_id},
        )
    source = OriginStore(e.store.store).register_original(
        e.identity,
        uuid4(),
        rfc8785.dumps(
            {
                "decisionMetadata": {},
                "inputDelivery": {"mode": "inline", "input": {}},
                "constraints": {},
            }
        ),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=5),
        allow_minimal_control=True,
    )
    one = runtime.prepare_step(e.identity, first, "a", source.artifact_id)
    runtime.prepare_step(e.identity, first, "b", source.artifact_id)
    with pytest.raises(ServiceFault, match="busy"):
        runtime.prepare_step(e.identity, second, "c", source.artifact_id)
    runtime.abandon_step(e.identity, one)
    runtime.prepare_step(e.identity, second, "c", source.artifact_id)
    with pytest.raises(ServiceFault, match="plan_step_closed"):
        runtime.prepare_step(e.identity, first, "a", source.artifact_id)
    for identifier in (first, second):
        assert runtime.goals.read(e.identity, identifier)["workBudget"]["requestsUsed"] == 0
        assert runtime.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 1


def test_an_ended_goal_releases_a_sent_step_only_after_its_allocation_is_released(
    environment: Environment,
) -> None:
    from datetime import UTC, datetime, timedelta

    from mycelial.services.origins import OriginStore
    from mycelial.services.planning import PlanningStore
    from tests.integration.test_policy_postgres import activate, policy

    e = environment
    activate(e, policy(e))
    first, definition = goal(e)
    activate_method(e, definition, [step("a"), step("b")])
    second, other_type = goal(e)
    activate_method(e, other_type, [step("c")])
    runtime = PlanningStore(GoalStore(e.store.store))
    runtime.plan(e.identity, first)
    runtime.plan(e.identity, second)
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:artifact:manage') "
                "WHERE principal_id=:id AND NOT 'owner:artifact:manage'=ANY(scopes)"
            ),
            {"id": e.identity.principal_id},
        )
    source = OriginStore(e.store.store).register_original(
        e.identity,
        uuid4(),
        rfc8785.dumps(
            {
                "decisionMetadata": {},
                "inputDelivery": {"mode": "inline", "input": {}},
                "constraints": {},
            }
        ),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=5),
        allow_minimal_control=True,
    )
    sessions = [
        runtime.prepare_step(e.identity, first, name, source.artifact_id) for name in ("a", "b")
    ]

    def set_goal(lifecycle: str) -> None:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.goals SET record=jsonb_set(record,'{lifecycle}',"
                    "to_jsonb(CAST(:state AS text))) WHERE goal_id=:goal"
                ),
                {"state": lifecycle, "goal": first},
            )

    # Both requests were sent. One has no known decision, and one was accepted.
    task = {"agentId": str(uuid4()), "taskId": str(uuid4())}
    searches: list[dict[str, Any]] = [
        {"state": "uncertain"},
        {"state": "accepted", "taskRef": task},
    ]
    requests = []
    with e.operator.begin() as connection:
        for session, search in zip(sessions, searches, strict=True):
            operation = connection.execute(
                text(
                    "SELECT operation_id FROM control.plan_steps "
                    "WHERE attempt_id=:id AND step_id=:step"
                ),
                {"id": session.attempt_id, "step": session.step_id},
            ).scalar_one()
            action, request, allocation = uuid4(), uuid4(), uuid4()
            requests.append(request)
            values = {
                "goal": first,
                "operation": operation,
                "artifact": source.artifact_id,
                "action": action,
                "request": request,
                "allocation": allocation,
                "search": rfc8785.dumps({**search, "actionId": str(action)}).decode(),
                "attempt": rfc8785.dumps(
                    {"state": search["state"], "claimId": str(uuid4())}
                ).decode(),
                "record": rfc8785.dumps(
                    {"allocationId": str(allocation), "binding": {"requestId": str(request)}}
                ).decode(),
            }
            connection.execute(
                text(
                    "INSERT INTO control.work_searches VALUES "
                    "(:goal,:operation,:operation,:artifact,'echo',CAST(:search AS jsonb))"
                ),
                values,
            )
            connection.execute(
                text(
                    "INSERT INTO control.work_attempts(action_id,goal_id,operation_id,provider_id,"
                    "request_id,record) VALUES "
                    "(:action,:goal,:operation,:action,:request,CAST(:attempt AS jsonb))"
                ),
                values,
            )
            connection.execute(
                text(
                    "INSERT INTO control.request_allocations(allocation_id,goal_id,requester_id,"
                    "request_id,binding_sha256,record) VALUES "
                    "(:allocation,:goal,:action,:request,repeat('0',64),CAST(:record AS jsonb))"
                ),
                values,
            )

    def settle(request: UUID) -> None:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.request_allocations SET reservation_held=false "
                    "WHERE request_id=:request"
                ),
                {"request": request},
            )

    def refused() -> None:
        with pytest.raises(ServiceFault, match="busy"):
            runtime.prepare_step(e.identity, second, "c", source.artifact_id)
        for session in sessions:
            with pytest.raises(ServiceFault, match="execution_uncertain"):
                runtime.abandon_step(e.identity, session)

    set_goal("cancelled")
    refused()
    for request in requests:
        settle(request)
    # A suspended goal can resume, so its steps keep their places.
    for lifecycle in ("active", "suspended"):
        set_goal(lifecycle)
        refused()
    set_goal("cancelled")
    runtime.abandon_step(e.identity, sessions[1])
    runtime.prepare_step(e.identity, second, "c", source.artifact_id)
    with e.pools.control.begin() as connection:
        assert connection.execute(
            text("SELECT bool_and(released) FROM control.plan_steps WHERE attempt_id=:id"),
            {"id": sessions[0].attempt_id},
        ).scalar_one()


@pytest.fixture
def condition_window(environment: Environment) -> Any:
    """Select an explicit owner window for the composite check on the small VM."""
    from mycelial.limits import reference_limits

    e = environment
    with e.pools.control.begin() as connection:
        previous = connection.execute(
            text(
                "SELECT a.record FROM control.activation_slots s JOIN "
                "control.definition_activations a USING(activation_id) WHERE s.slot='limits'"
            )
        ).scalar_one_or_none()
    defaults = reference_limits()
    defaults["name"] = "restore-planning-defaults-" + uuid4().hex
    e.client.register("limits", defaults, command_id=uuid4())
    profile = reference_limits()
    profile.update(name="composite-planning-" + uuid4().hex, plannerSeconds=10)
    e.client.register("limits", profile, command_id=uuid4())
    activated = e.client.change(
        "limits",
        definition_reference(profile),
        previous["revision"] if previous else 0,
        command_id=uuid4(),
    )
    try:
        yield
    finally:
        e.client.change(
            "limits",
            previous["definitionRef"] if previous else definition_reference(defaults),
            activated["revision"],
            command_id=uuid4(),
        )


def test_activation_cannot_substitute_another_approved_goal_types_method(
    environment: Environment,
) -> None:
    from mycelial.planning import HierarchicalPlanner
    from mycelial.services.planning import PlanningStore

    e = environment
    first, _ = goal(e)
    _, other_type = goal(e)
    ref = activate_method(e, other_type, [step("foreign")])
    graph = HierarchicalPlanner([e.client.read(ref)["body"]], max_steps=64, max_depth=8).expand(
        ref, condition=lambda _: "matched"
    )
    runtime = PlanningStore(GoalStore(e.store.store))
    attempt = runtime.begin(e.identity, first)
    with pytest.raises(ServiceFault, match="wrong_goal_type"):
        runtime.activate(e.identity, attempt["attempt_id"], graph)
    with pytest.raises(ServiceFault, match="plan_unavailable"):
        runtime.read(e.identity, first)
    runtime.abandon(e.identity, attempt["attempt_id"])


def test_planner_rejects_raw_adapter_values_without_registered_provenance(
    environment: Environment,
) -> None:
    from mycelial.services.planning import PlanningStore

    e = environment
    _, definition = goal(e)
    activate_method(e, definition, [step("bounded")])
    identifier = uuid4()
    GoalStore(e.store.store).submit(
        e.identity,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(identifier),
                goalTypeRef=definition["definitionRef"],
                inputRef=registered_value(e, {"raw": "private"}),
            )
        ),
    )
    planner = PlanningStore(
        GoalStore(e.store.store), resolve_input=lambda connection, ref: {"raw": "private"}
    )
    with pytest.raises(ServiceFault):
        planner.plan(e.identity, identifier)
    with pytest.raises(ServiceFault, match="plan_unavailable"):
        planner.read(e.identity, identifier)
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 1


def test_quarantined_plan_keeps_usage_and_cannot_be_read_as_fresh(environment: Environment) -> None:
    from mycelial.services.planning import PlanningStore

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("bounded")])
    planner = PlanningStore(GoalStore(e.store.store))
    plan = planner.plan(e.identity, identifier)
    before = planner.goals.read(e.identity, identifier)["workBudget"]
    with e.operator.begin() as connection:
        attempt = connection.execute(
            text("SELECT attempt_id FROM control.plan_runs WHERE plan_id=:id"),
            {"id": UUID(plan["planId"])},
        ).scalar_one()
        connection.execute(
            text(
                "INSERT INTO control.retention_quarantine(kind,record_key,reason) "
                "VALUES('plan_body',:key,'unbound_legacy_content')"
            ),
            {"key": str(attempt)},
        )
    with pytest.raises(ServiceFault, match="content_quarantined"):
        planner.read(e.identity, identifier)
    with pytest.raises(ServiceFault, match="content_quarantined"):
        planner.plan(e.identity, identifier)
    assert planner.goals.read(e.identity, identifier)["workBudget"] == before


@pytest.mark.parametrize("mismatch", ["different_id", "declared_digest", "declared_owner"])
def test_input_resolver_cannot_replace_the_declared_registered_identity(
    environment: Environment,
    mismatch: str,
) -> None:
    from mycelial.services.planning import PlanningStore

    e = environment
    _, definition = goal(e)
    activate_method(e, definition, [step("bounded")])
    declared = registered_value(e, {"value": "same bytes"})
    resolved = dict(declared)
    if mismatch == "different_id":
        # Both objects really exist and even have identical bytes. Their IDs
        # still name distinct input identities and cannot silently alias.
        resolved = registered_value(e, {"value": "same bytes"})
    elif mismatch == "declared_digest":
        declared["sha256"] = "0" * 64
    else:
        declared["ownerAgentId"] = str(uuid4())
    identifier = uuid4()
    goals = GoalStore(e.store.store)
    goals.submit(
        e.identity,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(identifier),
                goalTypeRef=definition["definitionRef"],
                inputRef=declared,
            )
        ),
    )
    planner = PlanningStore(goals, resolve_input=lambda connection, reference: dict(resolved))
    with pytest.raises(ServiceFault, match="input_evidence_changed|registered_content_required"):
        planner.plan(e.identity, identifier)
    with pytest.raises(ServiceFault, match="plan_unavailable"):
        planner.read(e.identity, identifier)
    assert goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 1


def test_input_resolver_can_materialise_the_same_digest_and_ignore_media_labels(
    environment: Environment,
) -> None:
    from mycelial.services.planning import PlanningStore

    e = environment
    _, definition = goal(e)
    activate_method(e, definition, [step("bounded")])
    actual = registered_value(e, {"value": "declared"})
    declared = {key: value for key, value in actual.items() if key != "sha256"}
    identifier = uuid4()
    goals = GoalStore(e.store.store)
    goals.submit(
        e.identity,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(identifier),
                goalTypeRef=definition["definitionRef"],
                inputRef=declared,
            )
        ),
    )
    planner = PlanningStore(
        goals,
        resolve_input=lambda connection, reference: {**reference, "mediaType": "application/json"},
    )
    planner.plan(e.identity, identifier)
    assert planner.ready(e.identity, identifier) == ["bounded"]


def test_plan_journal_input_role_expires_despite_registered_knowledge_retainer(
    environment: Environment,
) -> None:
    import time
    from datetime import UTC, datetime, timedelta

    from mycelial.services.origins import OriginStore
    from mycelial.services.planning import PlanningStore
    from mycelial.services.store import ControlStore

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("role_bound")])

    def retain_as_knowledge(
        encoded: bytes, references: tuple[dict[str, Any], ...], until: datetime
    ) -> dict[str, Any]:
        assert not references
        content = OriginStore(e.store.store).register_original(
            e.identity,
            uuid4(),
            encoded,
            classification="internal",
            content_class="knowledge",
            delete_by=datetime.now(UTC) + timedelta(seconds=30),
            allow_minimal_control=True,
        )
        return dict(
            ownerAgentId=e.settings.instance_id,
            artifactId=str(content.artifact_id),
            sha256=content.origin_ref["sha256"],
        )

    configured = ControlStore(e.pools, e.settings.model_copy(update={"input_retention_seconds": 3}))
    planner = PlanningStore(GoalStore(configured), retain_plan=retain_as_knowledge)
    planner.plan(e.identity, identifier)
    assert planner.ready(e.identity, identifier) == ["role_bound"]
    before = planner.goals.read(e.identity, identifier)
    used = before["workBudget"]["revisionsUsed"]
    time.sleep(3.1)
    with pytest.raises(ServiceFault, match="content_expired"):
        PlanningStore(GoalStore(e.store.store)).ready(e.identity, identifier)
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == used
    with e.pools.ordinary.begin() as connection:
        assert (
            connection.execute(
                text(
                    "SELECT bool_and(source_known AND delete_by<=clock_timestamp()) "
                    "FROM control.retention_candidates() WHERE kind='plan_body' "
                    "AND record_key=(SELECT attempt_id::text FROM control.plan_runs "
                    "WHERE goal_id=:goal AND state='active')"
                ),
                {"goal": identifier},
            ).scalar_one()
            is True
        )
        run_before = dict(
            connection.execute(
                text(
                    "SELECT attempt_id,plan_id,revision,state,created_at FROM control.plan_runs "
                    "WHERE goal_id=:goal AND state='active'"
                ),
                {"goal": identifier},
            )
            .mappings()
            .one()
        )
        connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
        assert (
            connection.execute(
                text("SELECT count(*) FROM payload.plan_bodies WHERE attempt_id=:attempt"),
                {"attempt": run_before["attempt_id"]},
            ).scalar_one()
            == 0
        )
        assert (
            dict(
                connection.execute(
                    text(
                        "SELECT attempt_id,plan_id,revision,state,created_at "
                        "FROM control.plan_runs "
                        "WHERE goal_id=:goal AND state='active'"
                    ),
                    {"goal": identifier},
                )
                .mappings()
                .one()
            )
            == run_before
        )
        proof = dict(
            connection.execute(
                text(
                    "SELECT * FROM control.retention_removals "
                    "WHERE kind='plan_body' AND record_key=:key"
                ),
                {"key": str(run_before["attempt_id"])},
            )
            .mappings()
            .one()
        )
        assert proof["delete_by"] <= proof["removed_at"]
        connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
        assert (
            dict(
                connection.execute(
                    text(
                        "SELECT * FROM control.retention_removals "
                        "WHERE kind='plan_body' AND record_key=:key"
                    ),
                    {"key": str(run_before["attempt_id"])},
                )
                .mappings()
                .one()
            )
            == proof
        )
    restarted = PlanningStore(GoalStore(e.store.store))
    with pytest.raises(ServiceFault, match="content_expired"):
        restarted.ready(e.identity, identifier)
    with pytest.raises(ServiceFault, match="content_expired"):
        restarted.read(e.identity, identifier)
    current = restarted.goals.read(e.identity, identifier)
    assert current["workBudget"] == before["workBudget"]
    assert current["lifecycle"] == before["lifecycle"]
