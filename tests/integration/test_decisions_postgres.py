"""Qualify installed decisions against real owner activation, grants and durable limits."""

from __future__ import annotations

import os
import platform
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from sqlalchemy import Connection, text

from mycelial.services.decisions import DecisionStore
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerCatalog
from tests.integration.test_policy_postgres import Environment, policy
from tests.integration.test_policy_postgres import environment as _environment
from tests.integration.test_restricted_workers import environment as _restricted_environment
from tests.test_decisions import installed

environment = _environment
restricted_environment = _restricted_environment

pytestmark = [
    pytest.mark.acceptance("A18", "A52", "A53", "A62", "A64", "A65", "A74", "A75"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_DECISION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/Keycloak decision compatibility qualification",
    ),
]


@pytest.fixture
def decisions(environment: Environment) -> Iterator[tuple[DecisionStore, dict[str, Any]]]:
    e = environment
    context = {
        "kind": "goal",
        "goalRef": {"agentId": e.settings.instance_id, "goalId": str(uuid4())},
    }

    def context_guard(connection: Connection, received: dict[str, Any]) -> None:
        # Explicit installed application-context seam. Real goal lifecycle is
        # ticket 21; this harness supplies only its own exact local context.
        if received != context:
            raise ServiceFault("job_authority_unavailable", 403)

    runtime = DecisionStore(e.store, WorkerCatalog(None), context_guard)
    try:
        yield runtime, context
    finally:
        # Fixture teardown only, never evidence of stopping in the assertions.
        with e.operator.begin() as connection:
            connection.execute(text("DELETE FROM control.decision_jobs"))


def register(
    e: Environment,
    runtime: DecisionStore,
    role: str = "policy_check",
    expression: str = "{'effect': 'allow', 'reasonCode': 'checked'}",
) -> dict[str, str]:
    handler = installed(e.fixture.directory, role, expression)
    registration = dict(handler.registration)
    # New immutable name for each synthetic installation in this shared fixture.
    registration["handlerRef"]["name"] += "-" + uuid4().hex
    from mycelial.policy import definition_reference
    from mycelial.services.worker_catalog import WorkerHandler

    registration["handlerRef"] = definition_reference(registration)
    ref = registration["handlerRef"]
    runtime.catalog.decisions[ref["sha256"]] = WorkerHandler(registration, handler.process, ())
    e.client.register("custom_handler", registration, command_id=uuid4())
    return dict(ref)


def deadline() -> datetime:
    return datetime.now(UTC) + timedelta(seconds=30)


def activate_policy(e: Environment, body: dict[str, Any]) -> None:
    from mycelial.policy import definition_reference

    e.client.register("policy", body, command_id=uuid4())
    with e.pools.control.begin() as connection:
        previous = (
            connection.execute(
                text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
            ).scalar_one_or_none()
            or 0
        )
    e.client.change("policy", definition_reference(body), previous, command_id=uuid4())


def test_registration_does_not_activate_and_revocation_blocks_fresh_use(
    environment: Environment, decisions: tuple[DecisionStore, dict[str, Any]]
) -> None:
    runtime, context = decisions
    ref = register(environment, runtime)
    with pytest.raises(ServiceFault, match="definition_unavailable"):
        runtime.execute(uuid4(), ref, context, {}, deadline())
    environment.client.change("custom_handler", ref, 0, command_id=uuid4())
    invocation = uuid4()
    result = runtime.execute(invocation, ref, context, {}, deadline())
    assert result.state == "valid"
    assert result.output == {"effect": "allow", "reasonCode": "checked"}
    with pytest.raises(ServiceFault, match="already_dispatched"):
        runtime.execute(invocation, ref, context, {}, deadline())
    environment.client.change("custom_handler", ref, 1, command="revoke", command_id=uuid4())
    with pytest.raises(ServiceFault, match="definition_unavailable"):
        runtime.execute(uuid4(), ref, context, {}, deadline())


def test_a_closed_class_stops_a_decision_of_a_restored_agent(
    environment: Environment, decisions: tuple[DecisionStore, dict[str, Any]]
) -> None:
    runtime, context = decisions
    ref = register(environment, runtime)
    environment.client.change("custom_handler", ref, 0, command_id=uuid4())
    with environment.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.restore_state(restore_id,backup_id,closed_epoch,"
                "head_sequence,head_sha256,projection_sha256) VALUES "
                "(gen_random_uuid(),gen_random_uuid(),1,0,repeat('a',64),repeat('a',64))"
            )
        )
        connection.execute(
            text(
                "INSERT INTO control.restore_enablements(class,revision,enabled,epoch,"
                "head_sequence,head_sha256,policy_activation_id,evidence_sha256,starts_at,"
                "ends_at) SELECT c,1,true,2,0,repeat('a',64),gen_random_uuid(),repeat('a',64),"
                "now()-interval '1 hour',now()+interval '1 hour' "
                "FROM unnest(ARRAY['configure','goals','execute']) c"
            )
        )
    calls = 0

    def close_at_the_end(connection: Connection) -> None:
        # The first call reserves the job. The class closes before the handler starts.
        nonlocal calls
        calls += 1
        if calls == 2:
            with environment.operator.begin() as operator:
                operator.execute(text("UPDATE control.restore_enablements SET enabled=false"))

    try:
        assert runtime.execute(uuid4(), ref, context, {}, deadline()).state == "valid"
        session, _, _ = runtime.prepare(uuid4(), ref, context, {}, deadline())
        runtime.guard(session)
        stopped = runtime.execute(uuid4(), ref, context, {}, deadline(), guard=close_at_the_end)
        assert stopped.state != "valid" and calls >= 2
        with pytest.raises(ServiceFault, match="^restored_operation_not_enabled$"):
            runtime.guard(session)
    finally:
        with environment.operator.begin() as connection:
            connection.execute(text("DELETE FROM control.restore_enablements"))
            connection.execute(text("DELETE FROM control.restore_state"))


def test_restart_preserves_two_uncertain_slots_and_rejects_stale_sessions(
    environment: Environment, decisions: tuple[DecisionStore, dict[str, Any]]
) -> None:
    runtime, context = decisions
    ref = register(environment, runtime)
    environment.client.change("custom_handler", ref, 0, command_id=uuid4())
    first, _, _ = runtime.prepare(uuid4(), ref, context, {}, deadline())
    second, _, _ = runtime.prepare(uuid4(), ref, context, {}, deadline())
    restarted = DecisionStore(environment.store, runtime.catalog, runtime.context_guard)
    with pytest.raises(ServiceFault, match="busy"):
        restarted.prepare(uuid4(), ref, context, {}, deadline())
    with pytest.raises(ServiceFault, match="authority"):
        restarted.guard(first)
    with pytest.raises(ServiceFault, match="authority"):
        restarted.guard(second)
    with pytest.raises(ServiceFault, match="stop_unknown"):
        restarted.reconcile(first.job_id)


def test_concurrent_preparations_cannot_borrow_control_capacity(
    environment: Environment, decisions: tuple[DecisionStore, dict[str, Any]]
) -> None:
    runtime, context = decisions
    ref = register(environment, runtime)
    environment.client.change("custom_handler", ref, 0, command_id=uuid4())
    # Warm schema validation; the parallel slice concerns durable admission.
    from mycelial.schema_validation import validate_instance

    validate_instance({}, {})

    def prepare() -> str:
        try:
            runtime.prepare(uuid4(), ref, context, {}, deadline())
            return "reserved"
        except ServiceFault as error:
            return error.code

    with ThreadPoolExecutor(max_workers=3) as pool:
        results = list(pool.map(lambda _: prepare(), range(3)))
    assert results.count("reserved") <= 2
    # Schema admission itself may decline concurrent helper use. Follow with
    # serial preparation to demonstrate the durable final boundary too.
    for _ in range(2 - results.count("reserved")):
        results.append(prepare())
    assert results.count("reserved") == 2
    assert prepare() == "busy"
    assert environment.client.activations()["items"]  # control plane still responds


def test_context_substitution_and_wrong_role_cannot_supply_policy_permission(
    environment: Environment, decisions: tuple[DecisionStore, dict[str, Any]]
) -> None:
    runtime, context = decisions
    ref = register(
        environment, runtime, "result_validator", "{'state': 'passed', 'reasonCode': 'ok'}"
    )
    environment.client.change("custom_handler", ref, 0, command_id=uuid4())
    other = {"kind": "goal", "goalRef": {"agentId": str(uuid4()), "goalId": str(uuid4())}}
    with pytest.raises(ServiceFault, match="authority"):
        runtime.prepare(uuid4(), ref, other, {}, deadline())
    body = policy(environment)
    body["customChecks"] = [ref]
    activate_policy(environment, body)
    result = runtime.evaluate_policy(
        "share.input", {"/data/classification": "internal"}, context, deadline()
    )
    assert result.effect == "deny"


@pytest.mark.parametrize(
    "effect,check_effect,expected",
    [
        ("allow", "allow", "allow"),
        ("deny", "allow", "deny"),
        ("require_approval", "allow", "require_approval"),
        ("allow", "require_approval", "require_approval"),
        ("allow", "deny", "deny"),
    ],
)
def test_successful_check_cannot_override_policy_precedence(
    environment: Environment,
    decisions: tuple[DecisionStore, dict[str, Any]],
    effect: str,
    check_effect: str,
    expected: str,
) -> None:
    runtime, context = decisions
    ref = register(
        environment,
        runtime,
        expression=repr(
            {"effect": check_effect, "reasonCode": "checked", "evidence": {"risk": "reviewed"}}
        ),
    )
    environment.client.change("custom_handler", ref, 0, command_id=uuid4())
    body = policy(environment, effect=effect)
    body["customChecks"] = [ref]
    activate_policy(environment, body)
    result = runtime.evaluate_policy(
        "share.input", {"/data/classification": "internal"}, context, deadline()
    )
    assert result.effect == expected


def test_real_owner_revocation_invalidates_inflight_ranker(
    environment: Environment, decisions: tuple[DecisionStore, dict[str, Any]]
) -> None:
    import time

    runtime, context = decisions
    marker = environment.fixture.directory / f"decision-started-{uuid4().hex}"
    expression = (
        f"(__import__('pathlib').Path({str(marker)!r}).touch(), "
        "__import__('time').sleep(1.5), {'orderedCandidates': []})[2]"
    )
    ref = register(environment, runtime, "ranker", expression)
    environment.client.change("custom_handler", ref, 0, command_id=uuid4())
    with ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(
            runtime.execute, uuid4(), ref, context, {"candidateIds": []}, deadline()
        )
        stop_wait = time.monotonic() + 8
        while not marker.exists() and time.monotonic() < stop_wait:
            time.sleep(0.01)
        assert marker.exists()
        environment.client.change("custom_handler", ref, 1, command="revoke", command_id=uuid4())
        result = running.result(timeout=12)
    assert result.state == "error"
    assert result.output is None
    assert result.process is not None and result.process.worker_instance is not None


@pytest.mark.skipif(
    not os.environ.get("MYCELIAL_ROOTLESS_SOCKET"),
    reason="requires the rootless engine; the restricted-workers workflow runs it",
)
@pytest.mark.parametrize("started", [False, True])
def test_reconciliation_uses_independent_launcher_evidence_and_preserves_spent_id(
    environment: Environment,
    decisions: tuple[DecisionStore, dict[str, Any]],
    restricted_environment: dict[str, Any],
    started: bool,
) -> None:
    import copy
    import time

    from mycelial.launcher import InstalledContainer
    from mycelial.policy import definition_reference
    from mycelial.services.worker_catalog import WorkerHandler

    original, context = decisions
    rootless = restricted_environment
    installed_handler = rootless["decision"]
    registration = copy.deepcopy(installed_handler.registration)
    registration["handlerRef"]["name"] += "-" + uuid4().hex
    registration["handlerRef"] = definition_reference(registration)
    reference = registration["handlerRef"]
    handler = InstalledContainer(registration, installed_handler.python, installed_handler.script)
    rootless["catalog"].handlers[reference["sha256"]] = handler
    rootless["launcher"].ready()
    catalog = WorkerCatalog(None, restricted=True)
    catalog.decisions[reference["sha256"]] = WorkerHandler(registration, handler, ())
    environment.client.register("custom_handler", registration, command_id=uuid4())
    environment.client.change("custom_handler", reference, 0, command_id=uuid4())
    # Explicit harness certificate provisioning binds this launcher to this
    # synthetic service identity. No runtime/worker controls the mapping.
    certificate = next(
        key for key, value in rootless["server"].agents.items() if value == rootless["agent"]
    )
    rootless["server"].agents[certificate] = environment.settings.instance_id
    try:
        runtime = DecisionStore(
            environment.store, catalog, original.context_guard, launcher=rootless["client"]
        )
        invocation = uuid4()
        session, job, _ = runtime.prepare(invocation, reference, context, {}, deadline())
        if started:
            launch = rootless["client"].call("launch", {"job": job, "input": {"mode": "slow"}})
            stop_wait = time.monotonic() + 5
            while time.monotonic() < stop_wait:
                response = rootless["client"].call("poll", launch)
                if response.get("event", {}).get("kind") == "ready":
                    break
            else:
                pytest.fail("decision worker did not complete trusted startup")
        restarted = DecisionStore(
            environment.store, catalog, original.context_guard, launcher=rootless["client"]
        )
        with pytest.raises(ServiceFault, match="authority"):
            restarted.guard(session)
        restarted.reconcile(invocation)
        with pytest.raises(ServiceFault, match="already_dispatched"):
            restarted.prepare(invocation, reference, context, {}, deadline())
        with pytest.raises(ServiceFault, match="already_dispatched"):
            delayed = copy.deepcopy(job)
            delayed["completeBy"] = deadline().isoformat().replace("+00:00", "Z")
            rootless["client"].call("launch", {"job": delayed, "input": {}})
        restarted.prepare(uuid4(), reference, context, {}, deadline())
        restarted.prepare(uuid4(), reference, context, {}, deadline())
        with pytest.raises(ServiceFault, match="busy"):
            restarted.prepare(uuid4(), reference, context, {}, deadline())
    finally:
        rootless["server"].agents[certificate] = rootless["agent"]
