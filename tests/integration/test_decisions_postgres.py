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
from tests.test_decisions import installed

environment = _environment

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
    environment.client.register("policy", body, command_id=uuid4())
    from mycelial.policy import definition_reference

    # CAS the current policy slot rather than assuming this shared fixture is empty.
    with environment.pools.control.begin() as connection:
        previous = (
            connection.execute(
                text("SELECT revision FROM control.activation_slots WHERE slot='policy'")
            ).scalar_one_or_none()
            or 0
        )
    environment.client.change("policy", definition_reference(body), previous, command_id=uuid4())
    result = runtime.evaluate_policy(
        "share.input", {"/data/classification": "internal"}, context, deadline()
    )
    assert result.effect == "deny"
