"""Drive a standing synthetic monitor through authenticated events and durable checks."""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import text

from examples.reference_apps.workflow import goal_definitions
from mycelial.services.delivery_client import DeliveryClient
from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore
from mycelial.services.operator import register_event_source
from mycelial.services.planning import PlanningStore
from mycelial.services.reassessment import GoalController
from mycelial.services.renewal import RenewalStore
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerCatalog
from tests.integration.reference_environment import ReferenceEnvironment, activate
from tests.integration.test_work_postgres import request_with_disclosure, session
from tools.human_fixture import HUMAN_AUDIENCE


def standing_monitor(demo: ReferenceEnvironment, input_reference: dict[str, Any]) -> None:
    """Show real wakeups, unchanged periodic checks and cumulative accounting after restart."""
    e = demo.work
    base, goals, owner, peer, provider, _ = e.disclosure.case
    catalog = WorkerCatalog(str(demo.requester_catalog))
    monitor = next(
        item.registration["handlerRef"]
        for item in catalog.decisions.values()
        if item.registration["handlerRef"]["name"] == "reference-monitor_check"
    )
    definition, method = goal_definitions(monitor, kind="standing")
    activate(e.disclosure.policies, "goal_type", definition)
    activate(e.disclosure.policies, "planning_method", method)
    identifier = uuid4()
    goals.submit(
        owner,
        rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(identifier),
                "goalTypeRef": definition["definitionRef"],
                "inputRef": input_reference,
                "requestLimit": 5,
            }
        ),
    )
    current = e.disclosure.origins.register_original(
        owner,
        uuid4(),
        b'{"healthy":true}',
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=5),
        allow_minimal_control=True,
    )

    def evidence(connection: Any, selected: UUID) -> GoalEvidence:
        if selected != identifier:
            raise ServiceFault("context_unavailable", 403)
        value = {"healthy": current.data == b'{"healthy":true}'}
        reference = {
            "ownerAgentId": base.fixture.agent_id,
            "artifactId": str(current.artifact_id),
            "sha256": current.origin_ref["sha256"],
        }
        return GoalEvidence(
            value, (reference,), datetime.fromisoformat(current.retention["deleteBy"]), True
        )

    planner = PlanningStore(goals, catalog=catalog, peer_identity=peer)
    outcomes = GoalOutcomeStore(planner, evidence=evidence)
    controller = GoalController(planner, owner, outcomes=outcomes)
    controller.watch(identifier, interval_seconds=1)
    controller.wake(identifier)
    assert controller.tick(identifier)
    initial = goals.read(owner, identifier)
    assert initial["lifecycle"] == "active" and initial["satisfaction"]["state"] == "satisfied"
    assert initial["workBudget"]["revisionsUsed"] == initial["workBudget"]["requestsUsed"] == 0
    credentials, subject = session(
        e.disclosure, HUMAN_AUDIENCE, ("owner:records:read", "owner:event:publish")
    )
    publisher_id = uuid4()
    with base.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals VALUES "
                "(:id,:issuer,:subject,:client,'owner_service',"
                "ARRAY['owner:records:read','owner:event:publish'],true,:owner,:agent,:network)"
            ),
            dict(
                id=publisher_id,
                issuer=base.fixture.issuer,
                subject=subject,
                client=credentials.client_id,
                owner=UUID(e.root_settings.owner_id or ""),
                agent=UUID(base.fixture.agent_id),
                network=UUID(e.settings.network_id),
            ),
        )
    source = "synthetic-health-" + uuid4().hex
    register_event_source(
        base.operator,
        publisher_id,
        source,
        "changed",
        "1",
        {
            "type": "object",
            "properties": {"signal": {"const": "changed"}},
            "required": ["signal"],
            "additionalProperties": False,
        },
    )
    controller.subscribe(identifier, publisher_id, source, {"name": "changed", "version": "1"})
    client = DeliveryClient(
        e.root_settings.control_origin,
        UUID(base.fixture.agent_id),
        credentials,
        tls=base.fixture.tls,
    )
    try:
        body: dict[str, Any] = {
            "sourceId": source,
            "eventId": uuid4().hex,
            "typeRef": {"name": "changed", "version": "1"},
            "payload": {"signal": "changed"},
        }
        with pytest.raises(ServiceFault, match="forbidden|not_found"):
            client.publish_event(rfc8785.dumps({**body, "sourceId": "unregistered-source"}))
        # The trusted observer changes its registered snapshot. The event carries
        # no health value, goal ID, approval, priority or replacement work budget.
        current = e.disclosure.origins.register_original(
            owner,
            uuid4(),
            b'{"healthy":false}',
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=5),
            allow_minimal_control=True,
        )
        receipt = client.publish_event(rfc8785.dumps(body))
        assert controller.ingest()
        assert controller.tick(identifier)
        assert planner.ready(owner, identifier) == ["profile", "checksum"]
        assert goals.read(owner, identifier)["workBudget"]["revisionsUsed"] == 1
        # An issued unit is charged even while its request has not been sent.
        # This isolates cumulative allowance from worker/concurrency completion.
        previous_case = e.disclosure.case
        e.disclosure.case = (base, goals, owner, peer, provider, goals.read(owner, identifier))
        try:
            request_with_disclosure(
                e,
                accept_seconds=60,
                input_seconds=90,
                complete_seconds=150,
                metadata={"mediaType": "application/octet-stream", "sizeBytes": 3},
            )
        finally:
            e.disclosure.case = previous_case
        budget = goals.read(owner, identifier)["workBudget"]
        assert budget["requestsUsed"] == budget["revisionsUsed"] == 1
        assert client.publish_event(rfc8785.dumps(body)) == receipt
        assert not controller.ingest()
        restarted_planner = PlanningStore(goals, catalog=catalog, peer_identity=peer)
        restarted_outcomes = GoalOutcomeStore(restarted_planner, evidence=evidence)
        restarted = GoalController(restarted_planner, owner, outcomes=restarted_outcomes)
        time.sleep(1.05)
        assert restarted.tick(identifier)
        assert goals.read(owner, identifier)["workBudget"] == budget
        assert RenewalStore(goals).process(owner, identifier) is None
        record = goals.read(owner, identifier)
        command = rfc8785.dumps(
            {
                "commandId": str(uuid4()),
                "goalId": str(identifier),
                "command": "suspend",
                "expectedRevision": record["revision"],
            }
        )
        suspended = goals.change(owner, identifier, command)
        assert goals.change(owner, identifier, command) == suspended
        restarted.wake(identifier)
        restarted.tick(identifier)
        retained = goals.read(owner, identifier)
        assert retained["lifecycle"] == "suspended" and retained["workBudget"] == budget
        print("reference: standing event, periodic check and restart preserve budgets", flush=True)
    finally:
        client.close()
        credentials.close()
