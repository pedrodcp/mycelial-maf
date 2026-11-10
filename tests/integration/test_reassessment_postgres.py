"""Exercise durable event driving through installed owner/controller boundaries."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.delivery import DeliveryStore
from mycelial.services.goals import GoalStore
from mycelial.services.operator import register_event_source
from mycelial.services.pagination import PageQuery
from mycelial.services.planning import PlanningStore
from mycelial.services.settings import ServiceFault
from tests.integration.test_planning_postgres import activate_method, goal
from tests.integration.test_policy_postgres import Environment
from tests.integration.test_policy_postgres import environment as _environment
from tests.test_planning import step

environment = _environment
pytestmark = [
    pytest.mark.acceptance("A21", "A22", "A26", "A27", "A46"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_REASSESSMENT_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit PostgreSQL/Keycloak reassessment qualification",
    ),
]


@pytest.fixture(autouse=True)
def close_test_goals(environment: Environment) -> Iterator[None]:
    """Close this module's roots through owner controls without lifting capacity limits."""
    yield
    goals = GoalStore(environment.store.store)
    records = goals.goals(environment.identity, PageQuery.parse(b"limit=100", directory=False))
    for record in records["items"]:
        if record["lifecycle"] in {"active", "blocked", "suspended"}:
            identifier = UUID(record["goalRef"]["goalId"])
            goals.change(
                environment.identity,
                identifier,
                rfc8785.dumps(
                    dict(
                        commandId=str(uuid4()),
                        goalId=str(identifier),
                        command="cancel",
                        expectedRevision=record["revision"],
                    )
                ),
            )


def test_monitoring_wakeup_retains_plan_and_allowances_after_restart(
    environment: Environment,
) -> None:
    from mycelial.services.reassessment import GoalController

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("only")])
    planner = PlanningStore(GoalStore(e.store.store))
    plan = planner.plan(e.identity, identifier)
    controller = GoalController(planner, e.identity)
    controller.watch(identifier, interval_seconds=60)
    controller.wake(identifier)
    restarted = GoalController(PlanningStore(planner.goals), e.identity)
    assert restarted.tick(identifier) is True
    assert restarted.tick(identifier) is False
    assert planner.read(e.identity, identifier) == plan
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 1


def test_required_revision_is_charged_once_and_changes_only_unstarted_work(
    environment: Environment,
) -> None:
    from mycelial.services.reassessment import GoalController

    e = environment
    identifier, definition = goal(e)
    old = activate_method(e, definition, [step("old")])
    planner = PlanningStore(GoalStore(e.store.store))
    first = planner.plan(e.identity, identifier)
    e.client.change("planning_method", old, 1, command_id=uuid4(), command="revoke")
    activate_method(e, definition, [step("new")])
    controller = GoalController(planner, e.identity, needs_revision=lambda *_: True)
    controller.wake(identifier)
    assert controller.tick(identifier)
    assert not controller.tick(identifier)
    revised = planner.read(e.identity, identifier)
    assert revised["planId"] != first["planId"]
    assert [value["stepId"] for value in revised["steps"]] == ["new"]
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 2


def publisher(e: Environment) -> tuple[AuthenticatedIdentity, str]:
    identifier, source = uuid4(), uuid4().hex
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals SELECT :id,issuer,:subject,client_id,"
                "'owner_service',ARRAY['owner:event:publish'],true,owner_id,agent_id,network_id "
                "FROM control.principals WHERE principal_id=:owner"
            ),
            {"id": identifier, "subject": str(identifier), "owner": e.identity.principal_id},
        )
    register_event_source(e.operator, identifier, source, "changed", "1", {"type": "integer"})
    return AuthenticatedIdentity(
        identifier, e.identity.receiver_id, "explicit-harness", "fresh"
    ), source


def event(source: str, event_id: str, payload: Any = 1, **fields: Any) -> bytes:
    return rfc8785.dumps(
        dict(
            sourceId=source,
            eventId=event_id,
            typeRef={"name": "changed", "version": "1"},
            payload=payload,
            **fields,
        )
    )


def test_individual_events_coalesce_and_lost_ack_cannot_create_a_revision(
    environment: Environment,
) -> None:
    from mycelial.services.reassessment import GoalController

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("only")])
    planner = PlanningStore(GoalStore(e.store.store))
    planner.plan(e.identity, identifier)
    controller = GoalController(planner, e.identity, needs_revision=lambda *_: True)
    controller.watch(identifier)
    identity, source = publisher(e)
    controller.subscribe(
        identifier, identity.principal_id, source, {"name": "changed", "version": "1"}
    )
    delivery = DeliveryStore(e.store.store)
    receipt = delivery.receive_event(identity, event(source, "first"))
    delivery.receive_event(identity, event(source, "second"))
    assert controller.ingest()
    assert controller.ingest()
    assert not controller.ingest()
    restarted = GoalController(
        PlanningStore(planner.goals), e.identity, needs_revision=lambda *_: True
    )
    assert restarted.tick(identifier)
    assert not restarted.tick(identifier)
    assert delivery.receive_event(identity, event(source, "first")) == receipt
    assert not restarted.ingest()
    assert not restarted.tick(identifier)
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 2
    with pytest.raises(ServiceFault, match="conflict"):
        delivery.receive_event(identity, event(source, "first", 2))
    with pytest.raises(ServiceFault, match="forbidden"):
        GoalController(planner, identity).wake(identifier)
    with pytest.raises(ServiceFault, match="forbidden"):
        delivery.receive_event(identity, event("forged", "third"))
    with pytest.raises(ServiceFault, match="invalid"):
        delivery.receive_event(identity, event(source, "third", "wrong-type"))


@pytest.mark.parametrize("command", ["suspend", "cancel"])
def test_events_and_periodic_checks_cannot_resume_stopped_goals(
    environment: Environment,
    command: str,
) -> None:
    from mycelial.services.reassessment import GoalController

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("only")])
    planner = PlanningStore(GoalStore(e.store.store))
    planner.plan(e.identity, identifier)
    retained = planner.goals.read(e.identity, identifier)
    planner.goals.change(
        e.identity,
        identifier,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(identifier),
                command=command,
                expectedRevision=retained["revision"],
            )
        ),
    )
    controller = GoalController(planner, e.identity, needs_revision=lambda *_: True)
    controller.watch(identifier, interval_seconds=1)
    controller.wake(identifier)
    assert controller.tick(identifier)
    after = planner.goals.read(e.identity, identifier)
    assert after["lifecycle"] == ("suspended" if command == "suspend" else "cancelled")
    assert after["workBudget"]["revisionsUsed"] == 1


def test_assessment_fault_rolls_back_pending_evaluation(environment: Environment) -> None:
    from mycelial.services.reassessment import GoalController

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("only")])
    planner = PlanningStore(GoalStore(e.store.store))
    planner.plan(e.identity, identifier)

    def fail(*_: Any) -> bool:
        raise ServiceFault("synthetic_crash")

    controller = GoalController(planner, e.identity, needs_revision=fail)
    controller.wake(identifier)
    with pytest.raises(ServiceFault, match="synthetic_crash"):
        controller.tick(identifier)
    recovered = GoalController(PlanningStore(planner.goals), e.identity)
    assert recovered.tick(identifier)
    assert not recovered.tick(identifier)
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 1


def test_concurrent_evaluators_charge_one_attempt(environment: Environment) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from mycelial.services.reassessment import GoalController

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("only")])
    planner = PlanningStore(GoalStore(e.store.store))
    planner.plan(e.identity, identifier)
    first = GoalController(planner, e.identity, needs_revision=lambda *_: True)
    second = GoalController(
        PlanningStore(planner.goals), e.identity, needs_revision=lambda *_: True
    )
    first.wake(identifier)
    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(lambda value: value.tick(identifier), [first, second]))
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 2
    assert not first.tick(identifier)


def test_periodic_check_recovers_a_relevant_planning_blocker(environment: Environment) -> None:
    import time

    from mycelial.services.reassessment import GoalController

    e = environment
    identifier, definition = goal(e)
    planner = PlanningStore(GoalStore(e.store.store))
    with pytest.raises(ServiceFault, match="no_approved_method"):
        planner.plan(e.identity, identifier)
    controller = GoalController(planner, e.identity)
    controller.watch(identifier, interval_seconds=1)
    activate_method(e, definition, [step("available")])
    time.sleep(1.05)
    assert controller.tick(identifier)
    retained = planner.goals.read(e.identity, identifier)
    assert retained["lifecycle"] == "active"
    assert retained["workBudget"]["revisionsUsed"] == 1
    assert planner.ready(e.identity, identifier) == ["available"]


def test_crash_after_spending_cannot_charge_the_event_again(environment: Environment) -> None:
    import time

    from mycelial.services.reassessment import GoalController

    class InterruptedPlanner(PlanningStore):
        def plan(
            self,
            identity: AuthenticatedIdentity,
            goal: UUID,
            *,
            revise: bool = False,
            evaluation: UUID | None = None,
        ) -> dict[str, Any]:
            self.begin(identity, goal, revise=revise, evaluation=evaluation)
            raise RuntimeError("synthetic_process_loss")

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("only")])
    planner = PlanningStore(GoalStore(e.store.store))
    planner.plan(e.identity, identifier)
    controller = GoalController(
        InterruptedPlanner(planner.goals), e.identity, needs_revision=lambda *_: True
    )
    controller.wake(identifier)
    with pytest.raises(RuntimeError, match="synthetic_process_loss"):
        controller.tick(identifier)
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 2
    time.sleep(7.1)
    recovered = GoalController(
        PlanningStore(planner.goals), e.identity, needs_revision=lambda *_: True
    )
    assert recovered.tick(identifier)
    assert not recovered.tick(identifier)
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 2
    recovered.wake(identifier)
    assert recovered.tick(identifier)
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 3


def test_expired_and_unsubscribed_events_cannot_trigger_work(environment: Environment) -> None:
    from mycelial.services.reassessment import GoalController

    e = environment
    identifier, definition = goal(e)
    activate_method(e, definition, [step("only")])
    planner = PlanningStore(GoalStore(e.store.store))
    planner.plan(e.identity, identifier)
    controller = GoalController(planner, e.identity, needs_revision=lambda *_: True)
    controller.watch(identifier)
    identity, source = publisher(e)
    controller.subscribe(
        identifier, identity.principal_id, source, {"name": "changed", "version": "1"}
    )
    delivery = DeliveryStore(e.store.store)
    delivery.receive_event(identity, event(source, "expired", expiresAt="2000-01-01T00:00:00Z"))
    unrelated, other_source = publisher(e)
    delivery.receive_event(unrelated, event(other_source, "irrelevant", subject=str(identifier)))
    assert controller.ingest()
    assert controller.ingest()
    assert not controller.tick(identifier)
    assert planner.goals.read(e.identity, identifier)["workBudget"]["revisionsUsed"] == 1


def test_reassessment_cannot_exceed_the_owner_revision_allowance(environment: Environment) -> None:
    from mycelial.services.reassessment import GoalController

    e = environment
    unused, definition = goal(e)
    activate_method(e, definition, [step("only")])
    planner = PlanningStore(GoalStore(e.store.store))
    # Close the helper's unused goal through the owner seam; the shared fixture
    # retains the production profile's eight-pursued-goal limit.
    unused_record = planner.goals.read(e.identity, unused)
    planner.goals.change(
        e.identity,
        unused,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(unused),
                command="cancel",
                expectedRevision=unused_record["revision"],
            )
        ),
    )
    identifier = uuid4()
    planner.goals.submit(
        e.identity,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(identifier),
                goalTypeRef=definition["definitionRef"],
                revisionLimit=1,
            )
        ),
    )
    first = planner.plan(e.identity, identifier)
    controller = GoalController(planner, e.identity, needs_revision=lambda *_: True)
    controller.wake(identifier)
    assert controller.tick(identifier)
    assert planner.read(e.identity, identifier) == first
    retained = planner.goals.read(e.identity, identifier)
    assert retained["workBudget"]["revisionsUsed"] == 1
    assert retained["workBudget"]["requestsUsed"] == 0
    assert "revision_allowance_exhausted" in retained["blockers"]
