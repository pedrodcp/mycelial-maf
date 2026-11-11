"""Exercise plan dispatch against the existing real independent-owner work harness."""

from __future__ import annotations

import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Event
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785

from mycelial.policy import definition_reference
from mycelial.services.pagination import DirectoryFilters
from mycelial.services.planning import PlanningStore, StepEvidence
from mycelial.services.requester import WorkPeer, WorkRequester
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerCatalog, WorkerHandler
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tests.test_decisions import installed
from tests.test_planning import step

allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A11", "A22", "A23", "A29", "A46"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_PLANNING_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real planning/work compatibility qualification",
    ),
]


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 90, "candidates": 3, "planner": 10}], indirect=True
)
def test_plan_dispatch_rechecks_authority_and_requires_requester_validation(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base, goals, owner, peer, _, _ = e.disclosure.case
    # This composite harness shares PostgreSQL across issuer/network/agent DBs.
    # Its 256 MiB fixture cap killed a backend during concurrent decision guards;
    # use an explicit bounded component profile, not a release-capacity claim.
    base.fixture.docker("update", "--memory", "512m", base.fixture.containers[0])
    policies = e.disclosure.policies
    checker = installed(
        base.fixture.directory, "goal_check", "{'outcome': 'matched', 'reasonCode': 'ok'}"
    )
    registration = checker.registration
    registration["handlerRef"]["name"] += uuid4().hex
    registration["handlerRef"] = definition_reference(registration)
    policies.register("custom_handler", registration, command_id=uuid4())
    policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    goal_type: dict[str, Any] = {
        "definitionRef": {"name": "planned-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        "kind": "finite",
        "inputSchema": {"type": "object"},
        "satisfactionCheckRefs": [registration["handlerRef"]],
    }
    goal_type["definitionRef"] = definition_reference(goal_type)
    policies.register("goal_type", goal_type, command_id=uuid4())
    policies.change("goal_type", goal_type["definitionRef"], 0, command_id=uuid4())
    identifier = uuid4()
    goals.submit(
        owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(identifier),
                "goalTypeRef": goal_type["definitionRef"],
            }
        ),
    )
    first = step("first")
    first["selectedContractRef"] = e.contract.publication()["contractRef"]
    first.update(
        capabilityName="echo",
        inputBindings=[
            {"targetPointer": "", "source": {"kind": "constant", "value": {"message": "hello"}}}
        ],
    )
    second = step("after", "sub")
    second.update(
        capabilityName="echo",
        inputBindings=[
            {
                "targetPointer": "",
                "source": {"kind": "step_output", "stepId": "sub", "pointer": "/steps/sub~1first"},
            }
        ],
    )
    leaf: dict[str, Any] = {
        "definitionRef": {"name": "leaf-" + uuid4().hex, "version": "1", "sha256": "0" * 64},
        "goalTypeRef": goal_type["definitionRef"],
        "conditionRefs": [],
        "preference": 10,
        "steps": [first],
    }
    leaf["definitionRef"] = definition_reference(leaf)
    policies.register("planning_method", leaf, command_id=uuid4())
    policies.change("planning_method", leaf["definitionRef"], 0, command_id=uuid4())
    subgoal = {
        "stepId": "sub",
        "kind": "subgoal",
        "goalTypeRef": goal_type["definitionRef"],
        "methodRef": leaf["definitionRef"],
        "dependencies": [],
        "inputBindings": [],
    }
    probe = dict(first)
    probe["stepId"] = "probe"
    method: dict[str, Any] = {
        "definitionRef": {
            "name": "planned-method-" + uuid4().hex,
            "version": "1",
            "sha256": "0" * 64,
        },
        "goalTypeRef": goal_type["definitionRef"],
        "conditionRefs": [],
        "preference": 0,
        "steps": [subgoal, second, probe],
    }
    method["definitionRef"] = definition_reference(method)
    policies.register("planning_method", method, command_id=uuid4())
    policies.change("planning_method", method["definitionRef"], 0, command_id=uuid4())
    observations: dict[str, StepEvidence] = {}

    class PausingCatalog(WorkerCatalog):
        """Let the harness interleave a revision before the installed check executes."""

        pause = False
        entered = Event()
        proceed = Event()

        def decision(self, reference: dict[str, Any]) -> WorkerHandler:
            handler = super().decision(reference)
            if self.pause:
                self.pause = False
                self.entered.set()
                if not self.proceed.wait(5):
                    raise ServiceFault("synthetic_check_timeout")
            return handler

    catalog = PausingCatalog(None)
    catalog.decisions[registration["handlerRef"]["sha256"]] = checker
    runtime = PlanningStore(
        goals,
        catalog=catalog,
        peer_identity=peer,
        evidence=lambda connection, goal, name: observations.get(name),
    )
    runtime.plan(owner, identifier)

    def stage(value: Any) -> UUID:
        return e.disclosure.origins.register_original(
            owner,
            uuid4(),
            rfc8785.dumps(
                {
                    "decisionMetadata": {"format": "json", "size": 10},
                    "inputDelivery": {"mode": "inline", "input": value},
                    "constraints": {},
                }
            ),
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=10),
            allow_minimal_control=True,
        ).artifact_id

    artifact = stage({"message": "hello"})
    from mycelial.services.reassessment import GoalController

    unused_goal = uuid4()
    goals.submit(
        owner,
        rfc8785.dumps(
            dict(
                commandId=str(uuid4()),
                goalId=str(unused_goal),
                goalTypeRef=goal_type["definitionRef"],
            )
        ),
    )
    runtime.plan(owner, unused_goal)
    unused = runtime.prepare_step(owner, unused_goal, "sub/first", artifact)
    unused_controller = GoalController(runtime, owner, needs_revision=lambda *_: True)
    unused_controller.wake(unused_goal)
    assert unused_controller.tick(unused_goal)
    runtime.abandon_step(owner, unused)
    with pytest.raises(ServiceFault, match="plan_step_closed"):
        runtime.prepare_step(owner, unused_goal, "sub/first", artifact)
    with pytest.raises(ServiceFault, match="plan_input_mismatch"):
        runtime.prepare_step(owner, identifier, "sub/first", stage({"message": "substituted"}))
    session = runtime.prepare_step(owner, identifier, "sub/first", artifact)
    requester = WorkRequester(
        base.authority.store,
        network=base.agent,
        peers={UUID(e.settings.instance_id): WorkPeer(e.client, e.preflight)},
        units={UUID(base.agent_settings.instance_id): e.units},
        originals={UUID(base.agent_settings.instance_id): e.source},
        authority=base.gate,
        context_authority=runtime.scope,
        compatibility_only=True,
    )
    with pytest.raises(ServiceFault, match="policy_denied|forbidden|inline_input_denied"):
        runtime.dispatch(session, requester)
    assert goals.read(owner, identifier)["workBudget"]["requestsUsed"] == 0
    policy = policies.read(e.source_policy["definitionRef"])["body"]
    policy.update(name="planned-request-" + uuid4().hex, allowInlineInput=True)
    policy["rules"].append(
        {
            "ruleId": "request-echo",
            "operations": ["work.request"],
            "when": {"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    )
    policies.register("policy", policy, command_id=uuid4())
    policies.change(
        "policy", definition_reference(policy), e.source_policy["revision"], command_id=uuid4()
    )
    result = runtime.dispatch(session, requester)
    until = time.monotonic() + 30
    while result["state"] != "accepted" and time.monotonic() < until:
        time.sleep(0.2)
        result = requester.advance(session)
    assert result["state"] == "accepted", result
    assert runtime.dispatch(session, requester)["taskRef"] == result["taskRef"]
    assert goals.read(owner, identifier)["workBudget"]["requestsUsed"] == 1
    # A changed plan retains the exact already accepted operation and contract.
    previous_session = session
    controller = GoalController(runtime, owner, needs_revision=lambda *_: True)
    controller.wake(identifier)
    assert controller.tick(identifier)
    assert goals.read(owner, identifier)["workBudget"]["revisionsUsed"] == 2
    assert requester.advance(previous_session)["taskRef"] == result["taskRef"]
    with pytest.raises(ServiceFault, match="plan_step_closed"):
        runtime.dispatch(previous_session, requester)
    session = runtime.prepare_step(owner, identifier, "sub/first", artifact)
    assert session.attempt_id != previous_session.attempt_id
    assert runtime.dispatch(session, requester)["taskRef"] == result["taskRef"]
    assert goals.read(owner, identifier)["workBudget"]["requestsUsed"] == 1

    retained = goals.read(owner, identifier)
    goals.change(
        owner,
        identifier,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(identifier),
                "expectedRevision": retained["revision"],
                "command": "suspend",
            }
        ),
    )
    assert requester.advance(session)["taskRef"] == result["taskRef"]
    with pytest.raises(ServiceFault, match="goal_stopped"):
        runtime.dispatch(session, requester)
    retained = goals.read(owner, identifier)
    goals.change(
        owner,
        identifier,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(identifier),
                "expectedRevision": retained["revision"],
                "command": "resume",
            }
        ),
    )
    # Explicit requester-evidence compatibility seam. This does not qualify a
    # provider worker or ticket 27's validator trust-selection integration.
    checked_output = e.disclosure.origins.register_derived(
        owner,
        uuid4(),
        rfc8785.dumps({"message": "hello"}),
        sources=(artifact,),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        content_class="result",
        allow_minimal_control=True,
    )
    checked_output_ref = dict(
        ownerAgentId=base.agent_settings.instance_id,
        artifactId=str(checked_output.artifact_id),
        sha256=checked_output.origin_ref["sha256"],
    )
    observations["sub/first"] = StepEvidence(
        result["taskRef"], True, True, False, False, {"message": "hello"}, checked_output_ref
    )
    assert runtime.ready(owner, identifier) == ["probe"]
    with pytest.raises(ServiceFault, match="plan_dependency_unverified"):
        runtime.prepare_step(owner, identifier, "after", artifact)
    observations["sub/first"] = StepEvidence(
        result["taskRef"], True, True, True, False, {"message": "hello"}, checked_output_ref
    )
    assert runtime.ready(owner, identifier) == ["sub", "probe"]
    catalog.pause = True
    with ThreadPoolExecutor(max_workers=1) as pool:
        checking = pool.submit(runtime.check_subgoal, owner, identifier, "sub")
        assert catalog.entered.wait(5)
        try:
            controller.wake(identifier)
            assert controller.tick(identifier)
        finally:
            catalog.proceed.set()
        assert checking.result(timeout=10) == "matched"
    assert runtime.ready(owner, identifier) == ["after", "probe"]
    session = runtime.prepare_step(owner, identifier, "sub/first", artifact)
    after = runtime.prepare_step(owner, identifier, "after", artifact)
    policies.change(
        "planning_method", method["definitionRef"], 1, command="revoke", command_id=uuid4()
    )
    with pytest.raises(ServiceFault, match="definition_unavailable"):
        runtime.dispatch(after, requester)
    retained = goals.read(owner, identifier)
    assert retained["satisfaction"] == {"state": "unknown"}
    assert retained["workBudget"]["requestsUsed"] == 1

    # A permitted repeat-safe retry that finds no current provider cannot release
    # the older accepted execution's slot or erase its original allocation.
    policies.change("planning_method", method["definitionRef"], 2, command_id=uuid4())
    published = e.network.directory(
        filters=DirectoryFilters(agent_id=UUID(e.settings.instance_id))
    )["entries"][0]
    e.network.publish_endpoint(
        UUID(e.settings.instance_id),
        e.settings.public_origin,
        [],
        published["revision"],
        reported_at=datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        command_id=uuid4(),
    )
    task = e.client.task(UUID(result["taskRef"]["taskId"]))
    retried = requester.retry(session, UUID(task["acceptedTerms"]["requestId"]))
    assert retried["state"] == "unfulfilled"
    with pytest.raises(ServiceFault, match="execution_uncertain"):
        runtime.abandon_step(owner, session)
    with pytest.raises(ServiceFault, match="busy"):
        runtime.prepare_step(owner, identifier, "probe", artifact)
    assert goals.read(owner, identifier)["workBudget"]["requestsUsed"] == 1

    # A revision cannot erase still-uncertain accepted work to recover capacity.
    current = runtime.read(owner, identifier)
    replacement = dict(method)
    replacement["definitionRef"] = {**method["definitionRef"], "version": "2"}
    replacement["steps"] = [probe]
    replacement["definitionRef"] = definition_reference(replacement)
    policies.register("planning_method", replacement, command_id=uuid4())
    policies.change("planning_method", replacement["definitionRef"], 3, command_id=uuid4())
    controller.wake(identifier)
    assert controller.tick(identifier)
    assert runtime.read(owner, identifier) == current
    retained = goals.read(owner, identifier)
    assert retained["workBudget"]["requestsUsed"] == 1
    assert retained["workBudget"]["revisionsUsed"] == 4
    assert (
        e.client.task(UUID(result["taskRef"]["taskId"]))["acceptedTerms"] == task["acceptedTerms"]
    )
