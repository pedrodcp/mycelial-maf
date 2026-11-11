"""Keep standing root spending distinct from released concurrency and child limits."""

from __future__ import annotations

import os
import platform
import time
from datetime import UTC, datetime, timedelta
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


def test_declines_release_concurrency_but_only_renewal_replenishes_spent_units(
    allocation_case: AllocationCase,
) -> None:
    e, goals, owner, peer, provider, _ = allocation_case
    policies = PolicyStore(goals.store)

    def activate(kind: str, body: dict[str, Any]) -> dict[str, str]:
        reference = definition_reference(body)
        policies.register(owner, rfc8785.dumps(dict(commandId=str(uuid4()), kind=kind, body=body)))
        policies.change(
            owner,
            rfc8785.dumps(
                dict(
                    commandId=str(uuid4()),
                    kind=kind,
                    definitionRef=reference,
                    command="activate",
                    expectedRevision=0,
                )
            ),
        )
        return reference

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
        activate("policy", owner_policy)

    # Cold trusted workers in this 4-CPU compatibility VM use an explicit owner
    # fixture window, as in the planning/outcome component cohorts.
    profile = reference_limits()
    profile.update(name="standing-spending-window", version="1", plannerSeconds=10)
    activate("limits", profile)
    handler = installed(
        e.fixture.directory,
        "goal_check",
        "{'outcome': 'not_matched' if channel.input['needed'] else 'matched', "
        "'reasonCode': 'work'}",
    )
    activate("custom_handler", handler.registration)
    definition: dict[str, Any] = dict(
        definitionRef=dict(name="standing-spending", version="1", sha256="0" * 64),
        kind="standing",
        inputSchema={"type": "object"},
        satisfactionCheckRefs=[handler.registration["handlerRef"]],
    )
    definition["definitionRef"] = definition_reference(definition)
    reference = activate("goal_type", definition)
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
    evidence = GoalEvidence(
        {"needed": True},
        (registered.reference({"needed": True}),),
        datetime.now(UTC) + timedelta(minutes=5),
        True,
    )
    outcomes = GoalOutcomeStore(PlanningStore(goals, catalog=catalog), evidence=lambda *_: evidence)
    assert outcomes.evaluate(owner, identifier)["satisfaction"]["state"] == "unsatisfied"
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
        name="standing-renew",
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
    activate("renewal_policy", policy)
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
    evidence = GoalEvidence(
        {"needed": False},
        (registered.reference({"needed": False}),),
        datetime.now(UTC) + timedelta(minutes=5),
        True,
    )
    outcomes.evaluate(owner, identifier)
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
