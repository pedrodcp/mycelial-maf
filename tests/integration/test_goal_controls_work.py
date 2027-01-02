"""Qualify root controls with independently owned work and real trusted-process workers."""

from __future__ import annotations

import json
import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from inspect import unwrap
from pathlib import Path
from threading import Event
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from mycelial.identity import ServiceTokenClient
from mycelial.identity.models import AuthenticatedIdentity, IdentityDenied
from mycelial.policy import definition_reference
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.goal_client import GoalClient
from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore
from mycelial.services.goal_work import GoalWorkStore, GoalWorkTracker
from mycelial.services.goals import GoalStore
from mycelial.services.origins import OriginStore
from mycelial.services.planning import PlanningStore, PlanStepSession
from mycelial.services.requester import WorkPeer, WorkRequester
from mycelial.services.settings import ServiceFault
from mycelial.services.work_client import WorkClient
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.services.worker_client import WorkerClient
from tests.integration.owner_commands import owner_commands
from tests.integration.retention_fixtures import RegisteredValues
from tests.integration.test_work_postgres import WorkEnvironment, session
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tests.integration.test_workers_postgres import install_worker
from tests.test_decisions import installed
from tests.test_planning import step
from tools.human_fixture import HUMAN_AUDIENCE
from tools.service_fixture import start_service, wait_for_service_ready

allocation_case = _allocation_case
# These cases intentionally retain accepted work without inventing requester
# validation. Give each one a fresh authority database so retained reservations
# cannot consume a later case's real running-task allowance.
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
disclosure_environment = _disclosure_environment
work_environment = _work_environment
pytestmark = [
    pytest.mark.acceptance("A10", "A26", "A27", "A28", "A32", "A33", "A34", "A35", "A50", "A51"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_OUTCOMES_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real goal/work/worker compatibility qualification",
    ),
]


@dataclass
class RootCase:
    goal: UUID
    goals: GoalStore
    owner: AuthenticatedIdentity
    planner: PlanningStore
    outcomes: GoalOutcomeStore
    requester: WorkRequester
    plan_session: PlanStepSession
    tracker: GoalWorkTracker
    client: GoalClient
    credentials: ServiceTokenClient


def root_case(
    e: WorkEnvironment,
    *,
    approval: bool = False,
    expiry: bool = False,
    work_client: WorkClient | None = None,
    allocation_client: AllocationClient | None = None,
) -> RootCase:
    """Install reviewed root criteria and policy through existing public provisioning seams."""
    base, goals, owner, peer, _, _ = e.disclosure.case
    fixture = base.fixture
    policies = e.disclosure.policies
    catalog = WorkerCatalog(None)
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
        catalog.decisions[registration["handlerRef"]["sha256"]] = handler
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
            effect="require_approval" if approval else "allow",
            reasonCode="owner_policy",
        )
    )
    policies.register("policy", policy, command_id=uuid4())
    policies.change(
        "policy", definition_reference(policy), e.source_policy["revision"], command_id=uuid4()
    )
    credentials, subject = session(
        e.disclosure,
        HUMAN_AUDIENCE,
        ("owner:records:read", "owner:goal:manage", "owner:task:manage"),
    )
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
                scopes=["owner:records:read", "owner:goal:manage", "owner:task:manage"],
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
    identifier = uuid4()
    body: dict[str, Any] = dict(
        commandId=str(uuid4()), goalId=str(identifier), goalTypeRef=definition["definitionRef"]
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
    if expiry:
        body["deadline"] = (
            (datetime.now(UTC) + timedelta(seconds=90)).isoformat().replace("+00:00", "Z")
        )
    client.submit(body)
    runtime = PlanningStore(goals, catalog=catalog, peer_identity=peer)
    runtime.plan(owner, identifier)
    artifact = e.disclosure.origins.register_original(
        owner,
        uuid4(),
        rfc8785.dumps(
            dict(
                decisionMetadata={"format": "json", "size": 10},
                inputDelivery={"mode": "inline", "input": {"message": "hello"}},
                constraints={},
            )
        ),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    ).artifact_id
    plan_session = runtime.prepare_step(owner, identifier, "echo", artifact)
    requester = WorkRequester(
        base.authority.store,
        network=base.agent,
        peers={UUID(e.settings.instance_id): WorkPeer(work_client or e.client, e.preflight)},
        units={UUID(base.agent_settings.instance_id): allocation_client or e.units},
        originals={UUID(base.agent_settings.instance_id): e.source},
        authority=base.gate,
        context_authority=runtime.scope,
        compatibility_only=True,
    )
    outcomes = GoalOutcomeStore(runtime)
    tracker = GoalWorkTracker(
        GoalWorkStore(goals),
        {UUID(e.settings.instance_id): e.client},
        roots={UUID(base.agent_settings.instance_id): e.units},
    )
    return RootCase(
        identifier,
        goals,
        owner,
        runtime,
        outcomes,
        requester,
        plan_session,
        tracker,
        client,
        credentials,
    )


class DelayedTaskClient(WorkClient):
    """Hold a real authenticated snapshot while another controller observes newer work."""

    def __init__(self, e: WorkEnvironment) -> None:
        super().__init__(
            e.client.origin,
            e.client.provider,
            e.client.requester,
            e.requester,
            tls=e.disclosure.case[0].fixture.tls,
        )
        self.entered, self.release = Event(), Event()

    def task(self, task_id: UUID) -> dict[str, Any]:
        snapshot = super().task(task_id)
        self.entered.set()
        if not self.release.wait(120):
            raise TimeoutError("delayed_task_snapshot")
        return snapshot


def accepted(case: RootCase) -> dict[str, Any]:
    result = case.planner.dispatch(case.plan_session, case.requester)
    until = time.monotonic() + 30
    while result["state"] != "accepted" and time.monotonic() < until:
        time.sleep(0.1)
        result = case.requester.advance(case.plan_session)
    assert result["state"] == "accepted", result
    return result


def change(case: RootCase, operation: str) -> None:
    current = case.client.read(case.goal)
    case.client.change(case.goal, current["revision"], command=operation, command_id=uuid4())


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 90, "candidates": 3, "planner": 10}], indirect=True
)
def test_suspension_closes_an_unsent_request_and_resume_cannot_revive_it(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    case = root_case(e, approval=True)
    try:
        result = case.planner.dispatch(case.plan_session, case.requester)
        assert result["state"] == "approval_required"
        before = case.client.read(case.goal)["workBudget"]["requestsUsed"]
        change(case, "suspend")
        rows = case.client.work(case.goal)["items"]
        assert len(rows) == 1
        assert rows[0]["requestState"] == "not_sent"
        assert rows[0]["withdrawalState"] == "confirmed"
        assert rows[0]["cancellationState"] == "none"
        change(case, "resume")
        with pytest.raises(ServiceFault, match="goal_request_closed|plan_step_closed"):
            case.planner.dispatch(case.plan_session, case.requester)
        assert case.client.read(case.goal)["workBudget"]["requestsUsed"] == before
        latest = case.client.work(case.goal)["items"][0]
        with pytest.raises(ServiceFault, match="conflict"):
            case.client.cancel_work(
                case.goal, UUID(latest["requestId"]), latest["revision"], command_id=uuid4()
            )
        with pytest.raises(ServiceFault, match="not_found"):
            case.client.work(uuid4())
    finally:
        case.client.close()
        case.credentials.close()


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 90, "candidates": 3, "planner": 10}], indirect=True
)
@pytest.mark.parametrize(
    "outcome", ["achieved", "suspended", "failed", "cancelled", "expired", "explicit_cancel"]
)
def test_root_outcome_preserves_live_work_and_independent_stopping(
    work_environment: WorkEnvironment,
    outcome: str,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(
        e,
        "echo",
        source=(
            "from mycelial.worker_channel import JobChannel\nimport time\n"
            f"channel=JobChannel.connect()\ntime.sleep({180 if outcome == 'expired' else 20})\n"
            "channel.result(channel.input)\n"
        ),
    )
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    case = root_case(e, expiry=outcome == "expired")
    delayed: DelayedTaskClient | None = None
    executor: ThreadPoolExecutor | None = None
    provider = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        result = accepted(case)
        request_id = UUID(
            e.client.task(UUID(result["taskRef"]["taskId"]))["acceptedTerms"]["requestId"]
        )
        task_id = UUID(result["taskRef"]["taskId"])
        until = time.monotonic() + 12
        task = provider.task(task_id)
        while task.get("progress") != "running" and time.monotonic() < until:
            time.sleep(0.1)
            task = provider.task(task_id)
        assert task.get("progress") == "running", task
        case.tracker.reconcile(case.goal, request_id)
        value = {
            "satisfied": outcome in {"achieved", "explicit_cancel"},
            "failed": outcome == "failed",
        }
        registered = RegisteredValues(OriginStore(case.goals.store), case.owner, (value,))
        facts = GoalEvidence(
            value,
            (registered.reference(value),),
            datetime.now(UTC) + timedelta(minutes=2),
            False,
        )
        case.outcomes = GoalOutcomeStore(case.planner, evidence=lambda *_: facts)
        if outcome in {"suspended", "cancelled"}:
            change(case, "suspend" if outcome == "suspended" else "cancel")
        elif outcome == "expired":
            until = time.monotonic() + 100
            while (
                case.client.read(case.goal)["lifecycle"] != "expired" and time.monotonic() < until
            ):
                time.sleep(0.1)
        else:
            case.outcomes.evaluate(case.owner, case.goal)
        expected = "achieved" if outcome == "explicit_cancel" else outcome
        assert case.client.read(case.goal)["lifecycle"] == expected
        snapshot = case.client.work(case.goal)["items"][0]
        if outcome in {"achieved", "suspended", "explicit_cancel"}:
            assert snapshot["cancelRequested"] is False
            assert provider.task(task_id)["cancellation"]["state"] == "none"
        delayed = DelayedTaskClient(e) if outcome == "explicit_cancel" else None
        executor = ThreadPoolExecutor(max_workers=1)
        pending = None
        if delayed is not None:
            late_tracker = GoalWorkTracker(GoalWorkStore(case.goals), {e.client.provider: delayed})
            pending = executor.submit(late_tracker.reconcile, case.goal, request_id)
            assert delayed.entered.wait(10)
        if outcome == "explicit_cancel":
            identifier = uuid4()
            command_result = case.client.cancel_work(
                case.goal, request_id, snapshot["revision"], command_id=identifier
            )
            assert command_result["cancellationState"] == "requested"
            assert (
                case.client.cancel_work(
                    case.goal, request_id, snapshot["revision"], command_id=identifier
                )
                == command_result
            )
            with pytest.raises(ServiceFault, match="conflict"):
                case.client.cancel_work(
                    case.goal, request_id, snapshot["revision"], command_id=uuid4()
                )
        until = time.monotonic() + 35
        snapshot = case.client.work(case.goal)["items"][0]
        while time.monotonic() < until:
            case.tracker.reconcile(case.goal, request_id)
            snapshot = case.client.work(case.goal)["items"][0]
            if outcome in {"achieved", "suspended"}:
                if snapshot.get("taskLifecycle") == "completed":
                    break
            elif snapshot["cancellationState"] == "confirmed":
                break
            time.sleep(0.2)
        if outcome in {"achieved", "suspended"}:
            assert snapshot["taskLifecycle"] == "completed", snapshot
            assert "resultRef" in snapshot
            assert provider.result(task_id) == rfc8785.dumps({"message": "hello"})
        elif snapshot["cancellationState"] != "confirmed":
            # The short form of a failed comparison hides the reason of the provider.
            pytest.fail(json.dumps([snapshot, provider.task(task_id)]))
        if delayed is not None:
            assert pending is not None
            delayed.release.set()
            pending.result(timeout=15)
            after_delay = case.client.work(case.goal)["items"][0]
            assert after_delay["providerRevision"] == snapshot["providerRevision"]
            assert after_delay["cancellationState"] == "confirmed"
            delayed.close()
        executor.shutdown(wait=True)
        assert case.client.read(case.goal)["lifecycle"] == expected
        assert case.outcomes.evaluate(case.owner, case.goal)["lifecycle"] == expected
        assert case.client.read(case.goal)["workBudget"]["requestsUsed"] == 1
        peer_owner = GoalClient(
            case.client.base.split("v1/owner/")[0], case.goals.agent, e.requester, tls=fixture.tls
        )
        try:
            with pytest.raises((ServiceFault, IdentityDenied)):
                peer_owner.work(case.goal)
        finally:
            peer_owner.close()
    finally:
        if delayed is not None:
            delayed.release.set()
            delayed.close()
        if executor is not None:
            executor.shutdown(wait=True)
        provider.close()
        case.client.close()
        case.credentials.close()


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 90, "candidates": 3, "planner": 10}], indirect=True
)
def test_root_cancellation_survives_provider_outage_and_controller_restart(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    fixture = base.fixture
    case = root_case(e)
    try:
        result = accepted(case)
        task_id = UUID(result["taskRef"]["taskId"])
        request_id = UUID(e.client.task(task_id)["acceptedTerms"]["requestId"])
        case.tracker.reconcile(case.goal, request_id)
        fixture.docker("stop", "--time", "1", e.container)
        change(case, "cancel")
        with pytest.raises(ServiceFault):
            case.tracker.reconcile(case.goal, request_id)
        unavailable = case.client.work(case.goal)["items"][0]
        assert unavailable["availability"] == "unavailable"
        assert unavailable["cancelRequested"] is True
        assert unavailable["cancellationState"] == "unconfirmed"
        assert case.client.read(case.goal)["lifecycle"] == "cancelled"

        # Both controllers recover durable owner intent, rather than inferring remote stop.
        fixture.docker("restart", "--time", "1", base.service_container)
        wait_for_service_ready(fixture, base.agent_settings, base.service_container)
        restored = GoalWorkTracker(
            GoalWorkStore(case.goals),
            {e.client.provider: e.client},
            roots={case.goals.agent: e.units},
        )
        with pytest.raises(ServiceFault):
            restored.reconcile(case.goal, request_id)
        assert case.client.work(case.goal)["items"][0]["cancellationState"] == "unconfirmed"
        fixture.docker("restart", "--time", "1", e.container)
        wait_for_service_ready(fixture, e.settings, e.container)
        # The restarted provider first waits for the end of its old ten-second lease.
        until = time.monotonic() + 40
        snapshot = unavailable
        while time.monotonic() < until:
            restored.reconcile(case.goal, request_id)
            snapshot = case.client.work(case.goal)["items"][0]
            if snapshot["cancellationState"] == "confirmed":
                break
            time.sleep(0.1)
        assert snapshot["cancellationState"] == "confirmed", snapshot
        assert snapshot["availability"] == "available"
        assert case.client.read(case.goal)["lifecycle"] == "cancelled"
        assert case.client.read(case.goal)["workBudget"]["requestsUsed"] == 1
    finally:
        case.client.close()
        case.credentials.close()


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 90, "candidates": 3, "planner": 10}], indirect=True
)
@pytest.mark.parametrize("owner_command", ["suspend", "cancel"])
def test_suspension_with_lost_acceptance_reply_preserves_the_actual_task(
    work_environment: WorkEnvironment,
    owner_command: str,
    tmp_path: Path,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    fixture = base.fixture
    # Deliberately omit an installed background client for this provider: only
    # the explicit compatibility controller can consume its actual decision.
    settings = e.root_settings.model_copy(
        update={"peer_authorities": {fixture.agent_id: base.agent_settings.public_origin}}
    )
    fixture.docker("stop", "--time", "1", base.service_container)
    base.service_container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    entered = Event()

    class LostDecisionClient(WorkClient):
        drop_replies = True

        def request(self, request_id: UUID, *, requester: UUID | None = None) -> dict[str, Any]:
            decision = super().request(request_id, requester=requester)
            if decision["decision"] == "accepted" and self.drop_replies:
                entered.set()
                # The provider committed an actual acceptance, but its caller
                # did not receive a usable reply. Never substitute a decision.
                raise ServiceFault("acceptance_reply_lost")
            return decision

    lost = LostDecisionClient(
        e.client.origin, e.client.provider, e.client.requester, e.requester, tls=fixture.tls
    )

    class ObservedAllocationClient(AllocationClient):
        def allocate(self, binding: dict[str, Any]) -> dict[str, Any]:
            before_claim = case.client.work(case.goal)["items"][0]
            assert before_claim["requestState"] == "not_sent"
            return super().allocate(binding)

    observed_units = ObservedAllocationClient(
        base.agent_settings.public_origin, e.units.agent, e.units.session, tls=fixture.tls
    )
    case = root_case(e, work_client=lost, allocation_client=observed_units)
    try:
        result = case.planner.dispatch(case.plan_session, case.requester)
        until = time.monotonic() + 25
        while not entered.is_set() and time.monotonic() < until:
            result = case.requester.advance(case.plan_session)
            time.sleep(0.1)
        assert entered.is_set(), result
        change(case, owner_command)
        uncertain = case.client.work(case.goal)["items"][0]
        request_id = UUID(uncertain["requestId"])
        assert uncertain["requestState"] == "uncertain"
        assert uncertain["withdrawalState"] == "requested"
        assert uncertain["cancelRequested"] is (owner_command == "cancel")
        # This controller has the fixed installed peer authority independently
        # of the deliberately absent background peer client.
        tracker = GoalWorkTracker(GoalWorkStore(case.goals), {e.client.provider: e.client})
        tracker.reconcile(case.goal, request_id)
        observed = case.client.work(case.goal)["items"][0]
        assert observed["requestState"] == "accepted"
        assert observed["withdrawalState"] == "accepted"
        assert observed["cancelRequested"] is (owner_command == "cancel")
        task = e.client.task(UUID(observed["taskRef"]["taskId"]))
        if owner_command == "suspend":
            assert task["cancellation"]["state"] == "none"
        lost.drop_replies = False
        late = case.requester.advance(case.plan_session)
        assert late["state"] == "accepted"
        assert late["taskRef"] == observed["taskRef"]
        expected = "suspended" if owner_command == "suspend" else "cancelled"
        assert case.client.read(case.goal)["lifecycle"] == expected
        assert case.client.read(case.goal)["workBudget"]["requestsUsed"] == 1
        # Retained owner authority can still stop this independently accepted task.
        with owner_commands(
            e.disclosure.case[0].fixture,
            e.disclosure.case[0].operator,
            e.root_settings,
            tmp_path,
            "owner:records:read",
            "owner:task:manage",
        ) as person:
            person.run(
                "goal cancel-task",
                *("--goal-id", case.goal, "--request-id", request_id),
                *("--expected-revision", observed["revision"], "--command-id", uuid4()),
            )
        until = time.monotonic() + 15
        while time.monotonic() < until:
            tracker.reconcile(case.goal, request_id)
            if case.client.work(case.goal)["items"][0]["cancellationState"] == "confirmed":
                break
            time.sleep(0.1)
        assert case.client.work(case.goal)["items"][0]["cancellationState"] == "confirmed"
    finally:
        observed_units.close()
        lost.close()
        case.client.close()
        case.credentials.close()
