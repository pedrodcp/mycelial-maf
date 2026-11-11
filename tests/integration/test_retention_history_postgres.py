"""Qualify expired journal reads without replaying already committed commands."""

from __future__ import annotations

import os
import platform
import time
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Connection, text

from mycelial.services.commands import CommandLedger, CommandTarget
from mycelial.services.coordinator import DeliveryCoordinator, OutgoingDelivery
from mycelial.services.delivery import DeliveryStore
from mycelial.services.goal_work import GoalWorkStore, GoalWorkTracker
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from tests.integration.test_delivery_postgres import delivery_fixture, event, prepare
from tests.integration.test_goal_controls_work import (
    accepted,
    allocation_case,
    authority_environment,
    change,
    disclosure_environment,
    root_case,
    work_environment,
)
from tests.integration.test_policy_postgres import Environment, environment
from tests.integration.test_work_postgres import WorkEnvironment
from tools.service_fixture import ServiceFixture

__all__ = [
    "environment",
    "allocation_case",
    "authority_environment",
    "disclosure_environment",
    "work_environment",
    "delivery_fixture",
]
pytestmark = [
    pytest.mark.acceptance("A19", "A71", "A76", "A77"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RETENTION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit PostgreSQL history retention component qualification",
    ),
]


@pytest.mark.parametrize("safety", [False, True])
def test_expired_command_result_preserves_binding_and_never_repeats_mutation(
    environment: Environment, safety: bool
) -> None:
    e = environment
    settings = e.settings.model_copy(update={"history_retention_seconds": 1})
    store = ControlStore(e.pools, settings)
    target = CommandTarget(
        "POST",
        "/retention-history-fixture",
        "owner:policy:manage",
        UUID(e.settings.instance_id),
        {},
    )
    command = uuid4()
    body = rfc8785.dumps({"commandId": str(command), "expectedRevision": 0})
    mutations: list[bool] = []

    def mutate(connection: object) -> dict[str, str]:
        mutations.append(True)
        return {"value": "private journal result"}

    ledger = CommandLedger(store, safety=safety)
    assert ledger.execute(
        e.identity, target, body, lock_revision=lambda connection: 0, mutate=mutate
    ) == {"value": "private journal result"}
    time.sleep(1.1)
    for attempt in (ledger, CommandLedger(ControlStore(e.pools, e.settings), safety=safety)):
        with pytest.raises(ServiceFault, match="content_expired"):
            attempt.execute(
                e.identity, target, body, lock_revision=lambda connection: 0, mutate=mutate
            )
    with e.pools.ordinary.begin() as connection:
        connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
        assert (
            connection.execute(
                text(
                    "SELECT count(*) FROM control.commands c "
                    "LEFT JOIN payload.command_results r USING(result_id) "
                    "LEFT JOIN payload.safety_command_results s USING(result_id) "
                    "WHERE c.command_id=:command AND r.body IS NULL AND s.body IS NULL"
                ),
                {"command": command},
            ).scalar_one()
            == 1
        )
    with pytest.raises(ServiceFault, match="content_expired"):
        CommandLedger(ControlStore(e.pools, e.settings), safety=safety).execute(
            e.identity, target, body, lock_revision=lambda connection: 0, mutate=mutate
        )
    with pytest.raises(ServiceFault, match="conflict"):
        ledger.execute(
            e.identity,
            target,
            rfc8785.dumps({"commandId": str(command), "expectedRevision": 1}),
            lock_revision=lambda connection: 1,
            mutate=mutate,
        )
    assert mutations == [True]
    with e.operator.begin() as connection:
        assert (
            connection.execute(
                text("SELECT count(*) FROM control.commands WHERE command_id=:command"),
                {"command": command},
            ).scalar_one()
            == 1
        )


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 90, "candidates": 3, "planner": 10}], indirect=True
)
def test_erased_accepted_request_keeps_control_identity_claim_and_charged_budget(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base = e.disclosure.case[0]
    case = root_case(e)
    previous_history = None
    try:
        result = accepted(case)
        task = e.client.task(UUID(result["taskRef"]["taskId"]))
        request = UUID(task["acceptedTerms"]["requestId"])
        budget = case.client.read(case.goal)["workBudget"]
        case.tracker.reconcile(case.goal, request)
        time.sleep(1.1)
        with base.operator.begin() as connection:
            previous_history = connection.execute(
                text("SELECT history_seconds FROM control.retention_policy WHERE singleton")
            ).scalar_one()
            connection.execute(text("UPDATE control.retention_policy SET history_seconds=1"))
        with base.authority.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
        with base.operator.begin() as connection:
            attempt = (
                connection.execute(
                    text(
                        "SELECT a.action_id,a.record,p.message FROM control.work_attempts a "
                        "LEFT JOIN payload.work_attempts p USING(action_id) WHERE a.request_id=:id"
                    ),
                    {"id": request},
                )
                .mappings()
                .one()
            )
            assert attempt["message"] is None
            assert "claimId" in attempt["record"]
            assert attempt["record"]["state"] == "accepted"
        # A restarted controller sees the same provider decision and stopping
        # target. Erasure neither recreates the request nor refunds its budget.
        assert case.requester.advance(case.plan_session) == result
        assert case.client.work(case.goal)["items"][0]["requestState"] == "accepted"
        change(case, "cancel")
        restored = GoalWorkTracker(
            GoalWorkStore(case.goals),
            {e.client.provider: e.client},
            roots={case.goals.agent: e.units},
        )
        restored.reconcile(case.goal, request)
        current = case.client.work(case.goal)["items"][0]
        assert current["requestState"] == "accepted"
        assert current["cancelRequested"] is True
        assert case.client.read(case.goal)["workBudget"]["requestsUsed"] == budget["requestsUsed"]
        with base.operator.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT count(*) FROM control.work_attempts WHERE request_id=:id"),
                    {"id": request},
                ).scalar_one()
                == 1
            )
    finally:
        if previous_history is not None:
            with base.operator.begin() as connection:
                connection.execute(
                    text("UPDATE control.retention_policy SET history_seconds=:seconds"),
                    {"seconds": previous_history},
                )
        case.client.close()
        case.credentials.close()


def test_expired_pending_event_never_runs_and_cleanup_releases_only_its_slot(
    delivery_fixture: ServiceFixture,
) -> None:
    original, identity, pools, operator = prepare(delivery_fixture, "history_event")
    settings = original.store.settings.model_copy(update={"history_retention_seconds": 1})
    store = DeliveryStore(ControlStore(pools, settings))
    coordinator = DeliveryCoordinator(store, compatibility_only=True)
    try:
        receipt = store.receive_event(identity, event())
        assert coordinator.acquire()
        time.sleep(1.1)

        def unexpected_handler(
            body: dict[str, Any], connection: Connection
        ) -> list[OutgoingDelivery]:
            pytest.fail("expired signal reached a business handler")

        assert coordinator.process_one(unexpected_handler) is False
        with pools.ordinary.begin() as connection:
            connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
            row = (
                connection.execute(
                    text(
                        "SELECT i.state,i.disposition,p.body FROM control.inbox i "
                        "LEFT JOIN payload.deliveries p ON p.id=i.receipt_id"
                    ),
                )
                .mappings()
                .one()
            )
            assert row["state"] == "processed"
            assert row["disposition"] == "expired_content"
            assert row["body"] is None
            assert (
                connection.execute(
                    text("SELECT inbox FROM control.delivery_usage WHERE singleton")
                ).scalar_one()
                == 0
            )
        assert (
            DeliveryStore(ControlStore(pools, original.store.settings)).receive_event(
                identity, event()
            )
            == receipt
        )
        assert coordinator.process_one(unexpected_handler) is False
    finally:
        pools.close()
        operator.dispose()
