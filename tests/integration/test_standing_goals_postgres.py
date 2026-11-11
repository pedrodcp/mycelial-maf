"""Exercise standing renewal at authenticated policy and root-authority seams."""

from __future__ import annotations

import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest

from mycelial.policy import definition_reference
from mycelial.services.goals import GoalStore
from mycelial.services.origins import OriginStore
from tests.integration.retention_fixtures import RegisteredValues
from tests.integration.test_goal_outcomes_postgres import close_goals, prepare
from tests.integration.test_planning_postgres import condition_window
from tests.integration.test_policy_postgres import Environment, environment

__all__ = ["close_goals", "condition_window", "environment"]
pytestmark = [
    pytest.mark.acceptance("A10", "A31", "A47", "A69"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_STANDING_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/Keycloak standing-goal qualification",
    ),
]


def activate(
    e: Environment, goal: UUID, *, enabled: bool = True, target_requests: int = 20
) -> dict[str, Any]:
    body: dict[str, Any] = dict(
        name="renew-" + uuid4().hex,
        version="1",
        ownerId=e.store.store.settings.owner_id,
        agentId=str(e.store.agent),
        goalRef=dict(agentId=str(e.store.agent), goalId=str(goal)),
        enabled=enabled,
    )
    if enabled:
        body.update(
            intervalSeconds=10,
            anchorAt=(datetime.now(UTC) - timedelta(hours=2)).isoformat().replace("+00:00", "Z"),
            targetRequestRemaining=target_requests,
            targetRevisionRemaining=5,
        )
    reference = definition_reference(body)
    e.client.register("renewal_policy", body, command_id=uuid4())
    e.client.change("renewal_policy", reference, 0, command_id=uuid4())
    if enabled:
        anchor = datetime.fromisoformat(body["anchorAt"])
        elapsed = (datetime.now(UTC) - anchor).total_seconds()
        time.sleep(10 - elapsed % 10 + 0.1)
    return reference


def test_disabled_by_default_and_concurrent_latest_interval_is_durable(
    environment: Environment,
) -> None:
    from mycelial.services.renewal import RenewalStore

    e = environment
    goal, planner, _ = prepare(e, kind="standing")
    renewal = RenewalStore(planner.goals)
    assert renewal.process(e.identity, goal) is None
    activate(e, goal)
    time.sleep(1.05)
    with ThreadPoolExecutor(max_workers=2) as pool:
        records = list(pool.map(lambda _: renewal.process(e.identity, goal), range(2)))
    assert records[0] == records[1]
    assert records[0] is not None and records[0]["intervalIndex"] >= 720
    assert records[0]["requestsBefore"] == {"ceiling": 20, "used": 0}
    assert records[0]["requestsAfter"] == {"ceiling": 20, "used": 0}
    restarted = RenewalStore(GoalStore(e.store.store))
    assert restarted.history(e.identity, goal) == [records[0]]
    assert restarted.process(e.identity, goal) == records[0]


def test_satisfied_standing_goal_observes_changes_before_planning(environment: Environment) -> None:
    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore
    from mycelial.services.reassessment import GoalController
    from mycelial.services.settings import ServiceFault
    from tests.integration.test_planning_postgres import activate_method
    from tests.test_planning import step

    e = environment
    goal, planner, definition = prepare(
        e,
        "{'outcome': 'matched' if channel.input['ok'] else 'not_matched', 'reasonCode': 'ok'}",
        kind="standing",
    )
    activate_method(e, definition, [step("check-again")])
    registered = RegisteredValues(
        OriginStore(e.store.store), e.identity, ({"ok": True}, {"ok": False})
    )
    evidence = GoalEvidence(
        {"ok": True},
        (registered.reference({"ok": True}),),
        datetime.now(UTC) + timedelta(minutes=2),
        True,
    )
    outcomes = GoalOutcomeStore(planner, evidence=lambda *_: evidence)
    controller = GoalController(planner, e.identity, outcomes=outcomes)
    controller.watch(goal)
    controller.wake(goal)
    assert controller.tick(goal)
    record = planner.goals.read(e.identity, goal)
    assert record["lifecycle"] == "active" and record["satisfaction"]["state"] == "satisfied"
    assert record["workBudget"]["revisionsUsed"] == 0
    with pytest.raises(ServiceFault, match="standing_work_not_required"):
        planner.begin(e.identity, goal)
    evidence = GoalEvidence(
        {"ok": False},
        (registered.reference({"ok": False}),),
        datetime.now(UTC) + timedelta(minutes=2),
        True,
    )
    controller.wake(goal)
    assert controller.tick(goal)
    assert planner.ready(e.identity, goal) == ["check-again"]
    retained_plan = planner.read(e.identity, goal)
    assert planner.goals.read(e.identity, goal)["workBudget"]["revisionsUsed"] == 1
    # A new satisfaction observation fences an already prepared plan's next dispatch.
    evidence = GoalEvidence(
        {"ok": True},
        (registered.reference({"ok": True}),),
        datetime.now(UTC) + timedelta(minutes=2),
        True,
    )
    outcomes.evaluate(e.identity, goal)
    assert planner.read(e.identity, goal) == retained_plan
    with pytest.raises(ServiceFault, match="standing_work_not_required"):
        planner.ready(e.identity, goal)


def test_renewal_preserves_manual_ceiling_and_separate_revision_spending(
    environment: Environment,
) -> None:
    import rfc8785

    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore
    from mycelial.services.renewal import RenewalStore
    from mycelial.services.settings import ServiceFault
    from tests.integration.test_planning_postgres import activate_method
    from tests.test_planning import step

    e = environment
    goal, planner, definition = prepare(
        e, "{'outcome': 'not_matched', 'reasonCode': 'work'}", kind="standing"
    )
    registered = RegisteredValues(OriginStore(e.store.store), e.identity, ({"observed": 1},))
    evidence = GoalEvidence(
        {"observed": 1},
        (registered.reference({"observed": 1}),),
        datetime.now(UTC) + timedelta(minutes=3),
        True,
    )
    GoalOutcomeStore(planner, evidence=lambda *_: evidence).evaluate(e.identity, goal)
    activate_method(e, definition, [step("only")])
    for _ in range(5):
        planner.plan(e.identity, goal, revise=True)
    with pytest.raises(ServiceFault, match="revision_allowance_exhausted"):
        planner.plan(e.identity, goal, revise=True)
    activate(e, goal)
    time.sleep(1.05)
    renewal = RenewalStore(planner.goals)
    first = renewal.process(e.identity, goal)
    assert first is not None
    assert first["revisionsBefore"] == {"ceiling": 5, "used": 5}
    assert first["revisionsAfter"] == {"ceiling": 10, "used": 5}
    planner.plan(e.identity, goal, revise=True)
    record = planner.goals.read(e.identity, goal)
    assert record["workBudget"]["revisionsUsed"] == 6
    assert record["workBudget"]["requestsUsed"] == 0
    # A separately submitted goal has a lower initial ceiling and a visible manual increase.
    other = uuid4()
    initial = planner.goals.submit(
        e.identity,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(other),
                goalTypeRef=definition["definitionRef"],
                requestLimit=5,
            )
        ),
    )
    increased = planner.goals.change(
        e.identity,
        other,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(other),
                command="increase_request_limit",
                expectedRevision=initial["revision"],
                newRequestLimit=50,
            )
        ),
    )
    assert increased["workBudget"]["requestLimit"] == 50
    # A target smaller than the manual increase never reduces that ceiling.
    reference = activate(e, other, target_requests=10)
    topup = renewal.process(e.identity, other)
    assert topup is not None
    assert topup["requestsAfter"] == {"ceiling": 50, "used": 0}
    e.client.change("renewal_policy", reference, 1, command="revoke", command_id=uuid4())
    assert planner.goals.read(e.identity, other)["workBudget"]["requestLimit"] == 50


@pytest.mark.parametrize("command", ["suspend", "cancel"])
def test_stopped_roots_never_receive_due_renewal(environment: Environment, command: str) -> None:
    from mycelial.services.renewal import RenewalStore
    from tests.integration.test_goal_outcomes_postgres import command as control

    e = environment
    goal, planner, _ = prepare(e, kind="standing")
    activate(e, goal)
    control(e, planner, goal, command)
    before = planner.goals.read(e.identity, goal)
    time.sleep(1.05)
    renewal = RenewalStore(planner.goals)
    assert renewal.process(e.identity, goal) is None
    assert renewal.history(e.identity, goal) == []
    assert planner.goals.read(e.identity, goal) == before


def test_finite_goal_activation_and_revoked_policy_are_denied(environment: Environment) -> None:
    from mycelial.services.renewal import RenewalStore
    from mycelial.services.settings import ServiceFault

    e = environment
    finite, _, _ = prepare(e)
    # The public API projects an unsupported lifecycle as its bounded conflict code.
    with pytest.raises(ServiceFault, match="conflict"):
        activate(e, finite)
    standing, planner, _ = prepare(e, kind="standing")
    reference = activate(e, standing)
    e.client.change("renewal_policy", reference, 1, command="revoke", command_id=uuid4())
    time.sleep(1.05)
    renewal = RenewalStore(planner.goals)
    assert renewal.process(e.identity, standing) is None
    assert renewal.history(e.identity, standing) == []


def test_storage_fault_rolls_back_topup_and_preserves_recovery(environment: Environment) -> None:
    from sqlalchemy import text

    from mycelial.services.renewal import RenewalStore
    from mycelial.services.settings import ServiceFault
    from mycelial.services.store import CONTROL_LIMIT

    e = environment
    goal, planner, _ = prepare(e, kind="standing")
    activate(e, goal)
    before = planner.goals.read(e.identity, goal)
    renewal = RenewalStore(planner.goals)
    with e.operator.begin() as connection:
        stored = connection.execute(
            text("SELECT control_bytes FROM control.storage_usage")
        ).scalar_one()
        connection.execute(
            text("UPDATE control.storage_usage SET control_bytes=:full"), {"full": CONTROL_LIMIT}
        )
    try:
        with pytest.raises(ServiceFault, match="rate_limited"):
            renewal.process(e.identity, goal)
        assert renewal.history(e.identity, goal) == []
        assert planner.goals.read(e.identity, goal) == before
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.storage_usage SET control_bytes=:stored"), {"stored": stored}
            )
    assert RenewalStore(GoalStore(e.store.store)).process(e.identity, goal) is not None


@pytest.mark.parametrize("evidence_kind", ["missing", "stale", "no_progress"])
def test_standing_work_requires_fresh_evidence_and_a_permitted_path(
    environment: Environment,
    evidence_kind: str,
) -> None:
    from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore
    from mycelial.services.settings import ServiceFault

    e = environment
    goal, planner, _ = prepare(
        e, "{'outcome': 'not_matched', 'reasonCode': 'work'}", kind="standing"
    )
    registered = RegisteredValues(OriginStore(e.store.store), e.identity, ({"observed": 1},))
    evidence = GoalEvidence(
        {"observed": 1},
        (registered.reference({"observed": 1}),),
        datetime.now(UTC) + timedelta(seconds=-1 if evidence_kind == "stale" else 60),
        evidence_kind != "no_progress",
    )
    outcomes = GoalOutcomeStore(
        planner, evidence=None if evidence_kind == "missing" else lambda *_: evidence
    )
    outcomes.evaluate(e.identity, goal)
    with pytest.raises(ServiceFault, match="standing_work_not_required"):
        planner.begin(e.identity, goal)
    assert planner.goals.read(e.identity, goal)["workBudget"]["revisionsUsed"] == 0


def test_disabled_policy_and_elapsed_deadline_never_top_up(environment: Environment) -> None:
    from mycelial.services.renewal import RenewalStore

    e = environment
    disabled, planner, _ = prepare(e, kind="standing")
    activate(e, disabled, enabled=False)
    renewal = RenewalStore(planner.goals)
    assert renewal.process(e.identity, disabled) is None
    elapsed, _, _ = prepare(e, kind="standing", deadline_seconds=0.5)
    activate(e, elapsed)
    assert renewal.process(e.identity, elapsed) is None
    assert renewal.history(e.identity, elapsed) == []


def test_downtime_uses_latest_interval_without_accumulating_unused_allowance(
    environment: Environment,
) -> None:
    from mycelial.services.renewal import RenewalStore

    e = environment
    goal, planner, _ = prepare(e, kind="standing")
    activate(e, goal)
    renewal = RenewalStore(planner.goals)
    first = renewal.process(e.identity, goal)
    assert first is not None
    time.sleep(20.1)
    latest = RenewalStore(GoalStore(e.store.store)).process(e.identity, goal)
    assert latest is not None and latest["intervalIndex"] >= first["intervalIndex"] + 2
    assert latest["requestsAfter"] == {"ceiling": 20, "used": 0}
    assert latest["revisionsAfter"] == {"ceiling": 5, "used": 0}
    assert len(renewal.history(e.identity, goal)) == 2
