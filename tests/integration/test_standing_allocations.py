"""Keep standing root spending distinct from released concurrency and child limits."""

from __future__ import annotations

import os
import platform
import random
import threading
import time
from collections import Counter
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.limits import reference_limits
from mycelial.policy import definition_reference, parse_policy_toml
from mycelial.services.allocations import AllocationStore
from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore
from mycelial.services.goals import GoalStore
from mycelial.services.origins import OriginStore
from mycelial.services.planning import PlanningStore
from mycelial.services.policy import PolicyStore
from mycelial.services.renewal import RenewalStore
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerCatalog
from tests.integration.retention_fixtures import RegisteredValues
from tests.integration.test_goals_postgres import (
    AllocationCase,
    allocation_case,
    authority_environment,
    request_binding,
)
from tests.test_decisions import installed

__all__ = ["allocation_case", "authority_environment"]
pytestmark = [
    pytest.mark.acceptance("A31", "A47", "A69"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_STANDING_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real network/PostgreSQL standing allocation qualification",
    ),
]


@dataclass(frozen=True)
class StandingRoot:
    """Hold one standing goal whose check just said that work is needed."""

    goal: dict[str, Any]
    identifier: UUID
    outcomes: GoalOutcomeStore
    needed: Callable[[bool], None]


def activate(goals: GoalStore, owner: Any, kind: str, body: dict[str, Any]) -> dict[str, str]:
    """Register one definition and activate it over an earlier one in the same slot."""
    policies = PolicyStore(goals.store)
    reference = definition_reference(body)
    policies.register(owner, rfc8785.dumps(dict(commandId=str(uuid4()), kind=kind, body=body)))
    with goals.store.pools.control.begin() as connection:
        revision = connection.execute(
            text(
                "SELECT a.record FROM control.activation_slots s JOIN "
                "control.definition_activations a USING(activation_id) WHERE s.slot=:slot"
            ),
            {"slot": kind},
        ).scalar_one_or_none()
    policies.change(
        owner,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                kind=kind,
                definitionRef=reference,
                command="activate",
                expectedRevision=0 if revision is None else revision["revision"],
            )
        ),
    )
    return reference


def standing_root(case: AllocationCase, *, outstanding: int = 4) -> StandingRoot:
    """Submit a standing goal with five requests and evaluate its check."""
    e, goals, owner, _, _, _ = case

    # Registered evidence uses the real source owner. Test provisioning grants
    # only that owner's ingestion scope and preserves any already active policy.
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,"
                "'owner:artifact:manage') WHERE principal_id=:id "
                "AND NOT ('owner:artifact:manage'=ANY(scopes))"
            ),
            {"id": owner.principal_id},
        )
    with e.pools.control.begin() as connection:
        active_policy = connection.execute(
            text("SELECT 1 FROM control.activation_slots WHERE slot='policy'")
        ).scalar_one_or_none()
    if active_policy is None:
        owner_policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
        owner_policy.update(
            name="standing-evidence-" + uuid4().hex,
            ownerId=goals.store.settings.owner_id,
            agentId=goals.store.settings.instance_id,
        )
        activate(goals, owner, "policy", owner_policy)

    # Cold trusted workers in this 4-CPU compatibility VM use an explicit owner
    # fixture window, as in the planning/outcome component cohorts.
    profile = reference_limits()
    profile.update(
        name="standing-window-" + uuid4().hex,
        version="1",
        plannerSeconds=10,
        rootOutstandingLimit=outstanding,
    )
    activate(goals, owner, "limits", profile)
    handler = installed(
        e.fixture.directory,
        "goal_check",
        "{'outcome': 'not_matched' if channel.input['needed'] else 'matched', "
        "'reasonCode': 'work'}",
    )
    handler.registration["handlerRef"]["name"] += uuid4().hex
    handler.registration["handlerRef"] = definition_reference(handler.registration)
    activate(goals, owner, "custom_handler", handler.registration)
    definition: dict[str, Any] = dict(
        definitionRef=dict(name="standing-" + uuid4().hex, version="1", sha256="0" * 64),
        kind="standing",
        inputSchema={"type": "object"},
        satisfactionCheckRefs=[handler.registration["handlerRef"]],
    )
    definition["definitionRef"] = definition_reference(definition)
    reference = activate(goals, owner, "goal_type", definition)
    identifier = uuid4()
    goal = goals.submit(
        owner,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(identifier),
                goalTypeRef=reference,
                requestLimit=5,
            )
        ),
    )
    catalog = WorkerCatalog(None)
    catalog.decisions[handler.registration["handlerRef"]["sha256"]] = handler
    registered = RegisteredValues(
        OriginStore(goals.store), owner, ({"needed": True}, {"needed": False})
    )
    needed = True
    outcomes = GoalOutcomeStore(
        PlanningStore(goals, catalog=catalog),
        evidence=lambda *_: GoalEvidence(
            {"needed": needed},
            (registered.reference({"needed": needed}),),
            datetime.now(UTC) + timedelta(minutes=5),
            True,
        ),
    )

    def change(value: bool) -> None:
        nonlocal needed
        needed = value

    assert outcomes.evaluate(owner, identifier)["satisfaction"]["state"] == "unsatisfied"
    return StandingRoot(goal, identifier, outcomes, change)


def test_declines_release_concurrency_but_only_renewal_replenishes_spent_units(
    allocation_case: AllocationCase,
) -> None:
    e, goals, owner, peer, provider, _ = allocation_case
    root = standing_root(allocation_case)
    goal, identifier = root.goal, root.identifier
    allocations = AllocationStore(goals, e.gate)

    def spend() -> dict[str, Any]:
        unit = allocations.allocate(peer, rfc8785.dumps(dict(binding=request_binding(e, goal))))
        allocations.observe_acceptance(
            provider,
            UUID(unit["allocationId"]),
            dict(
                state="declined",
                reportedByAgentId=e.fixture.second_agent_id,
                observedAt=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            ),
        )
        assert allocations.outstanding(owner, identifier) == 0
        return unit

    for _ in range(5):
        spend()
    with pytest.raises(ServiceFault, match="request_allowance_exhausted"):
        spend()
    anchor = datetime.now(UTC)
    policy = dict(
        name="standing-renew-" + uuid4().hex,
        version="1",
        ownerId=goals.store.settings.owner_id,
        agentId=str(goals.agent),
        goalRef=goal["goalRef"],
        enabled=True,
        intervalSeconds=1,
        anchorAt=anchor.isoformat().replace("+00:00", "Z"),
        targetRequestRemaining=20,
        targetRevisionRemaining=5,
    )
    activate(goals, owner, "renewal_policy", policy)
    time.sleep(1.05)
    with pytest.raises(ServiceFault, match="forbidden"):
        RenewalStore(goals).process(peer, identifier)
    with pytest.raises(ServiceFault, match="forbidden"):
        RenewalStore(goals).history(peer, identifier)
    renewed = RenewalStore(goals).process(owner, identifier)
    assert renewed is not None
    assert renewed["requestsAfter"] == {"ceiling": 25, "used": 5}
    for _ in range(19):
        unit = spend()
        assert unit["inheritedLimits"]["goalRequestUnits"] == 20
    binding = request_binding(e, goal)
    pending = allocations.allocate(peer, rfc8785.dumps(dict(binding=binding)))
    with pytest.raises(ServiceFault, match="request_allowance_exhausted"):
        spend()
    # Satisfaction fences a first provider claim even though a unit was already issued.
    root.needed(False)
    root.outcomes.evaluate(owner, identifier)
    with pytest.raises(ServiceFault, match="standing_work_not_required"):
        allocations.claim(
            provider, rfc8785.dumps(dict(allocationId=pending["allocationId"], binding=binding))
        )
    assert allocations.outstanding(owner, identifier) == 1
    budget = goals.read(owner, identifier)["workBudget"]
    assert budget == dict(requestLimit=25, requestsUsed=25, revisionLimit=5, revisionsUsed=0)
    current = goals.read(owner, identifier)
    goals.change(
        owner,
        identifier,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(identifier),
                command="cancel",
                expectedRevision=current["revision"],
            )
        ),
    )


@pytest.mark.parametrize("seed", [1, 2])
def test_seeded_spending_increases_and_renewals_never_lose_or_repeat_a_unit(
    allocation_case: AllocationCase, seed: int
) -> None:
    """Mix requests, retransmissions, owner increases, renewals and stops at the same time."""
    chance = random.Random(seed)  # noqa: S311 - a repeatable test order, not a secret
    e, goals, owner, peer, provider, _ = allocation_case
    root = standing_root(allocation_case, outstanding=20)
    goal, identifier = root.goal, root.identifier
    policy = dict(
        name="seeded-renew-" + uuid4().hex,
        version="1",
        ownerId=goals.store.settings.owner_id,
        agentId=str(goals.agent),
        goalRef=goal["goalRef"],
        enabled=True,
        intervalSeconds=1,
        anchorAt=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        targetRequestRemaining=2,
        targetRevisionRemaining=5,
    )
    activate(goals, owner, "renewal_policy", policy)
    issued: dict[str, dict[str, Any]] = {}
    refused: list[str] = []
    ceilings: list[int] = []
    lock = threading.Lock()

    def attempt(call: Callable[[], dict[str, Any] | None]) -> dict[str, Any] | None:
        """Repeat one unchanged call while only a lock or the disk makes it wait."""
        for _ in range(40):
            try:
                return call()
            except ServiceFault as error:
                if error.status != 503:
                    with lock:
                        refused.append(error.code)
                    return None
            time.sleep(0.05)
        raise AssertionError("the store stayed unavailable")

    def spend(binding: dict[str, Any], decline: bool) -> None:
        content = rfc8785.dumps(dict(binding=binding))
        unit = attempt(lambda: AllocationStore(goals, e.gate).allocate(peer, content))
        if unit is None:
            return
        with lock:
            earlier = issued.setdefault(binding["requestId"], unit)
        assert earlier["allocationId"] == unit["allocationId"]
        if decline:
            report = dict(
                state="declined",
                reportedByAgentId=e.fixture.second_agent_id,
                observedAt=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            )
            attempt(
                lambda: AllocationStore(goals, e.gate).observe_acceptance(
                    provider, UUID(unit["allocationId"]), report
                )
            )

    def command(name: str, **values: Any) -> dict[str, Any] | None:
        current = goals.read(owner, identifier)
        body = dict(
            commandId=str(uuid4()),
            goalId=str(identifier),
            command=name,
            expectedRevision=current["revision"],
        )
        if name == "increase_request_limit":
            body["newRequestLimit"] = current["workBudget"]["requestLimit"] + values["by"]
        return attempt(lambda: goals.change(owner, identifier, rfc8785.dumps(body)))

    def increase(by: int) -> None:
        record = command("increase_request_limit", by=by)
        if record is not None:
            with lock:
                ceilings.append(record["workBudget"]["requestLimit"])

    def renew() -> None:
        attempt(lambda: RenewalStore(goals).process(owner, identifier))

    def pause() -> None:
        if command("suspend") is not None:
            for _ in range(20):
                if command("resume") is not None:
                    return
            raise AssertionError("the goal was not resumed")

    for _ in range(4):
        jobs: list[Callable[[], None]] = [renew, renew, pause]
        jobs += [partial(increase, chance.randint(1, 3)) for _ in range(2)]
        for _ in range(5):
            binding = request_binding(e, goal)
            job = partial(spend, binding, chance.random() < 0.5)
            jobs += [job] * chance.choice((1, 2))  # Two calls are one request sent again.
        chance.shuffle(jobs)
        with ThreadPoolExecutor(max_workers=5) as pool:
            for future in [pool.submit(job) for job in jobs]:
                future.result(timeout=60)
        time.sleep(chance.uniform(0.2, 1.1))  # Another renewal interval can start.
        budget = goals.read(owner, identifier)["workBudget"]
        assert budget["requestsUsed"] == len(issued) <= budget["requestLimit"]
        assert budget["requestLimit"] >= max(ceilings, default=5)
    print(f"seed {seed}: {len(issued)} units, refusals {Counter(refused)}, {budget}", flush=True)
    with e.operator.begin() as connection:
        rows = connection.execute(
            text("SELECT count(*) FROM control.request_allocations WHERE goal_id=:goal"),
            {"goal": identifier},
        ).scalar_one()
    assert rows == len(issued)
    history = RenewalStore(goals).history(owner, identifier)
    intervals = [record["intervalIndex"] for record in history]
    assert intervals and len(intervals) == len(set(intervals)), "one interval renews one time"
    for record in history:
        assert record["requestsAfter"]["used"] == record["requestsBefore"]["used"]
        assert record["requestsAfter"]["ceiling"] == max(
            record["requestsBefore"]["ceiling"], record["requestsBefore"]["used"] + 2
        )
    assert command("cancel") is not None
