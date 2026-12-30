"""Capture root goal_work controls (ticket 46 N4, S4) through the installed owner API.

The root agent runs with a recovery journal profile (``capture_root``), so it is
enrolled for child and first-bound capture. Its planning and requester SQL
therefore runs as the registered producer inside a container that shares the
installed service's read-only mounts (``tools.recovery_goal_work_fixture``),
never in the host test process. Owner registrations, goal submission, goal
controls and the work page use the installed HTTPS owner API.
"""

from __future__ import annotations

import os
import platform
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from inspect import unwrap
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.identity import ServiceTokenClient
from mycelial.policy import definition_reference
from mycelial.services.goal_client import GoalClient
from mycelial.services.settings import ServiceFault
from tests.integration.test_work_postgres import WorkEnvironment, session
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment
from tests.test_decisions import installed
from tests.test_planning import step
from tools.human_fixture import HUMAN_AUDIENCE
from tools.recovery_goal_work_fixture import plan_dispatch
from tools.recovery_requester_fixture import requester_call

# Capture enrollment is durable and bound to one authority database and custody;
# each case needs its own, or a later case inherits an enrolled root.
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CHILD_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed goal/work services, TLS PostgreSQL and child custody",
    ),
]

CAPTURED = {
    "acceptance": 90,
    "candidates": 3,
    "planner": 10,
    "capture_root": True,
    "custody_bytes": 67108864,
}


@dataclass
class CapturedRoot:
    """Identifiers of one installed root goal; no in-process store is retained."""

    goal: UUID
    artifact: UUID
    principal: UUID
    client: GoalClient
    credentials: ServiceTokenClient


def _root(e: WorkEnvironment, *, effect: str = "require_approval") -> CapturedRoot:
    """Install approval-gated root criteria and a goal through the installed owner API."""
    base, _goals, owner, _peer, _provider, _goal = e.disclosure.case
    fixture = base.fixture
    policies = e.disclosure.policies
    references = []
    for field in ("satisfied", "failed"):
        handler = installed(
            fixture.directory,
            "goal_check",
            "{'outcome': 'matched' if channel.input['"
            + field
            + "'] else 'not_matched', 'reasonCode':'criteria'}",
        )
        registration = handler.registration
        registration["handlerRef"]["name"] += uuid4().hex
        registration["handlerRef"] = definition_reference(registration)
        policies.register("custom_handler", registration, command_id=uuid4())
        policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
        references.append(registration["handlerRef"])
    definition: dict[str, Any] = dict(
        definitionRef={"name": "root-outcome-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        kind="finite",
        inputSchema={"type": "object"},
        satisfactionCheckRefs=[references[0]],
        terminalFailureCheckRefs=[references[1]],
    )
    definition["definitionRef"] = definition_reference(definition)
    policies.register("goal_type", definition, command_id=uuid4())
    policies.change("goal_type", definition["definitionRef"], 0, command_id=uuid4())
    policy = policies.read(e.source_policy["definitionRef"])["body"]
    policy.update(name="goal-request-" + uuid4().hex, allowInlineInput=True)
    policy["rules"].append(
        dict(
            ruleId="goal-echo",
            operations=["work.request"],
            when={"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            effect=effect,
            reasonCode="owner_policy",
        )
    )
    policies.register("policy", policy, command_id=uuid4())
    policies.change(
        "policy", definition_reference(policy), e.source_policy["revision"], command_id=uuid4()
    )
    first = step("echo")
    first.update(
        capabilityName="echo",
        selectedContractRef=e.contract.publication()["contractRef"],
        inputBindings=[
            {"targetPointer": "", "source": {"kind": "constant", "value": {"message": "hello"}}}
        ],
    )
    method: dict[str, Any] = dict(
        definitionRef={"name": "root-method-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        goalTypeRef=definition["definitionRef"],
        conditionRefs=[],
        preference=0,
        steps=[first],
    )
    method["definitionRef"] = definition_reference(method)
    policies.register("planning_method", method, command_id=uuid4())
    policies.change("planning_method", method["definitionRef"], 0, command_id=uuid4())
    roles = ("owner:records:read", "owner:goal:manage", "owner:task:manage")
    credentials, subject = session(e.disclosure, HUMAN_AUDIENCE, roles)
    with base.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals VALUES (:id,:issuer,:subject,:client, "
                "'owner_service',:scopes,true,:owner,:agent,:network)"
            ),
            dict(
                id=uuid4(),
                issuer=fixture.issuer,
                subject=subject,
                client=credentials.client_id,
                scopes=list(roles),
                owner=UUID(base.agent_settings.owner_id),
                agent=UUID(base.agent_settings.instance_id),
                network=UUID(base.agent_settings.network_id),
            ),
        )
    client = GoalClient(
        base.agent_settings.control_origin,
        UUID(base.agent_settings.instance_id),
        credentials,
        tls=fixture.tls,
    )
    goal = uuid4()
    client.submit(
        dict(
            commandId=str(uuid4()),
            goalId=str(goal),
            goalTypeRef=definition["definitionRef"],
        )
    )
    # The input original is registered as the producer, like the requester rig.
    artifact = uuid4()
    registered = requester_call(
        fixture,
        base.service_container,
        {
            "operation": "register",
            "principalId": str(owner.principal_id),
            "contentId": str(artifact),
            "deleteBy": (datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
            "body": {
                "decisionMetadata": {"format": "json", "size": 10},
                "inputDelivery": {"mode": "inline", "input": {"message": "hello"}},
                "constraints": {},
            },
        },
    )
    assert registered == {"registered": True, "contentId": str(artifact)}, registered
    return CapturedRoot(goal, artifact, owner.principal_id, client, credentials)


def _dispatch(e: WorkEnvironment, root: CapturedRoot, *, plan: bool = False) -> dict[str, Any]:
    base = e.disclosure.case[0]
    return plan_dispatch(
        base.fixture,
        base.service_container,
        {
            "principalId": str(root.principal),
            "goalId": str(root.goal),
            "stepId": "echo",
            "artifactId": str(root.artifact),
            "plan": plan,
        },
    )


def _change(root: CapturedRoot, operation: str) -> None:
    current = root.client.read(root.goal)
    root.client.change(root.goal, current["revision"], command=operation, command_id=uuid4())


def _relays(e: WorkEnvironment, action: UUID) -> list[tuple[str, bool]]:
    with e.disclosure.case[0].operator.begin() as connection:
        rows = connection.execute(
            text(
                "SELECT capsule->'plan'->>'operation',terminal_receipt IS NOT NULL "
                "FROM control.recovery_child_changes "
                "WHERE family='goal_work' AND subject=:action ORDER BY ordinal"
            ),
            {"action": action},
        ).all()
    return [(row[0], row[1]) for row in rows]


def _gaps(e: WorkEnvironment, action: UUID) -> int:
    with e.disclosure.case[0].operator.begin() as connection:
        return int(
            connection.execute(
                text(
                    "SELECT count(*) FROM control.recovery_child_gaps "
                    "WHERE family='goal_work' AND subject=:action"
                ),
                {"action": action},
            ).scalar_one()
        )


def _action(e: WorkEnvironment, goal: UUID) -> UUID:
    with e.disclosure.case[0].operator.begin() as connection:
        return UUID(
            str(
                connection.execute(
                    text("SELECT action_id FROM control.work_attempts WHERE goal_id=:goal"),
                    {"goal": goal},
                ).scalar_one()
            )
        )


@pytest.mark.parametrize("authority_environment", ["child_goal_publish"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_goal_close_publishes_before_the_page_and_exact_reads_reuse_it(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    root = _root(e)
    try:
        assert _dispatch(e, root, plan=True) == {"state": "approval_required"}
        _change(root, "suspend")
        action = _action(e, root.goal)
        rows = root.client.work(root.goal)["items"]
        assert rows[0]["withdrawalState"] == "confirmed"
        relays = _relays(e, action)
        # N4: the close is the latest change and its terminal precedes the page.
        # S4: every earlier root observation of this row is published as well.
        assert relays and relays[-1] == ("goal_work_changed", True)
        assert all(published for _, published in relays), relays
        # A repeated read records no new change and still requires the same proof.
        assert root.client.work(root.goal)["items"] == rows
        assert _relays(e, action) == relays
        # The closed goal denies any further step binding or dispatch.
        closed = _dispatch(e, root)
        assert closed.get("error") in {"goal_stopped", "goal_request_closed", "plan_step_closed"}, (
            closed
        )
    finally:
        root.client.close()
        root.credentials.close()


@pytest.mark.parametrize("authority_environment", ["child_goal_outage"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_goal_close_commits_during_custody_outage_and_dependents_stay_denied(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    assert e.recovery_journal is not None
    root = _root(e)
    try:
        assert _dispatch(e, root, plan=True) == {"state": "approval_required"}
        action = _action(e, root.goal)
        e.recovery_journal.pause_custodian()
        try:
            # N4 is mandatory: the owner's suspension commits with a durable gap,
            # but cannot be acknowledged without proof (pending maps to the
            # public ``temporarily_unavailable`` category).
            with pytest.raises(ServiceFault, match="temporarily_unavailable"):
                _change(root, "suspend")
        finally:
            e.recovery_journal.resume_custodian()
        assert root.client.read(root.goal)["lifecycle"] == "suspended"
        assert _gaps(e, action) == 1
        # The gap keeps the pending proof explicit; dependents never trust the row.
        with pytest.raises(ServiceFault, match="temporarily_unavailable"):
            root.client.work(root.goal)
        assert _gaps(e, action) == 1
        denied = _dispatch(e, root)
        assert denied.get("error") in {
            "goal_stopped",
            "goal_request_closed",
            "journal_capture_pending",
        }, denied
    finally:
        root.client.close()
        root.credentials.close()
