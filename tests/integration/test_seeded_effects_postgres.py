"""Break seeded commits around approved outside actions and count each real effect.

The outside service keeps its own ledger, so a repeated effect cannot hide in MAF's records.
"""

from __future__ import annotations

import os
import platform
import random
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.broker_http import BrokerHttp
from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceFault
from tests.integration.test_approvals_postgres import (
    Environment,
    authority_environment,
    broker_environment,
    environment,
    propose,
)
from tests.integration.test_broker_postgres import make_broker
from tools.commit_fault_fixture import CommitPoint, commit_fault, persistent

__all__ = ["authority_environment", "broker_environment", "environment"]
pytestmark = [
    pytest.mark.acceptance("A06", "A08", "A55", "A66", "A67", "A78"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_SEEDED_FAULT_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real seeded fault qualification",
    ),
]

# In the order of one action: proposal, owner's grant, spent grant and claim, receipt.
POINTS = (
    CommitPoint("broker_actions", "INSERT", "drop"),
    CommitPoint("approvals", "INSERT", "drop"),
    CommitPoint("approvals", "UPDATE", "drop", 1),
    CommitPoint("approvals", "UPDATE", "drop", 2),
    CommitPoint("broker_actions", "UPDATE", "drop", 1),
    CommitPoint("broker_actions", "UPDATE", "drop", 2),
    None,
)
SEEDS = (1, 2)
ANSWERS = ("/effects/add", "/effects/lost", "/effects/failed")


@pytest.mark.parametrize("seed", SEEDS)
def test_seeded_action_faults_spend_one_grant_and_cause_at_most_one_effect(
    environment: Environment, seed: int
) -> None:
    chance = random.Random(seed)  # noqa: S311 - a repeatable test order, not a secret
    e, b = environment, environment.broker
    propose(e, 1)  # Activates the policy that requires an approval.
    fixture = b.authority.fixture
    administrator = fixture.operator_settings().model_copy(
        update={"name": b.authority.agent_settings.database.name}
    )
    reference = definition_reference(b.manifest.model_dump(mode="json"))
    owner = persistent(e.client)
    cases = [(point, path) for point in POINTS for path in ANSWERS]
    # One fixed order for all seeds, so that together they use every case.
    random.Random(36).shuffle(cases)  # noqa: S311 - a repeatable test order, not a secret
    for number, (point, path) in enumerate(cases[seed - 1 :: len(SEEDS)]):
        amount = seed * 1000 + number
        callers = chance.choice((1, 3))
        print(f"seed-{seed}-round-{number}: {point} {path} callers={callers}", flush=True)
        key = uuid4().hex
        with nullcontext() if point is None else commit_fault(administrator, point) as fault:
            broker = persistent(b.broker)
            proposed = broker.execute(b.session, key, reference, path, {"amount": amount})
            approval, action = (
                UUID(proposed.intent["approvalRef"]),
                UUID(proposed.intent["actionId"]),
            )
            assert b.destination.effects.count({"amount": amount}) == 0
            owner.change(approval, 1, command="grant", command_id=uuid4())

            def resume(_: int, action: UUID = action) -> Any:
                # Each caller is a new broker without memory of an earlier try.
                http = BrokerHttp(tls=b.destination.tls)
                try:
                    return persistent(make_broker(b, http)).resume_approval(b.session, action)
                finally:
                    http.close()

            with ThreadPoolExecutor(max_workers=callers) as pool:
                list(pool.map(resume, range(callers)))
            if fault is not None:
                assert fault.reached(), f"{point} was not reached"
        final = b.broker.inspect(b.session, action)
        effects = b.destination.effects.count({"amount": amount})
        assert effects == 1, "one grant gives one effect, whatever answer was lost"
        if final.receipt is None:
            # The receipt was lost after the effect. MAF says so and never sends again.
            assert final.intent["state"] == "uncertain"
        elif path == "/effects/add":
            assert final.receipt["outcome"] == "succeeded"
        else:
            assert final.receipt["effectState"] == "unknown"
        spent = owner.read(approval)
        assert spent["state"] == "consumed" and spent["actionIntentId"] == str(action)
        with pytest.raises(ServiceFault, match="conflict"):
            owner.change(approval, spent["revision"], command="grant", command_id=uuid4())
        with b.authority.operator.begin() as connection:
            rows = connection.execute(
                text("SELECT count(*) FROM control.broker_actions WHERE action_id=:id"),
                {"id": action},
            ).scalar_one()
        assert rows == 1
