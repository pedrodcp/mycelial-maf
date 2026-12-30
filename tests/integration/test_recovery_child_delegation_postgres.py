"""Delegated child binding, stop intent and observation keep child proof (ticket 46).

The provider (agent b) runs with a recovery journal profile, so it is enrolled
for child capture. Its child requester therefore runs as the registered
producer inside a container sharing the provider service's read-only mounts
(``tools.recovery_delegation_fixture``). The root agent (agent a) also
publishes the echo contract, so a child of the provider's accepted parent task
is requested from the root, as in ``test_delegation_postgres.py``.

* R4: ``child_bound`` pins the parent acceptance transaction and the parent
  ``completeBy``. A child deadline later than the parent's is denied, also
  while the provider's custody is stopped and after a provider restart.
* N5: the stop intent (``child_stop_intent``) holds terminal proof before the
  stop message leaves. While its terminal is held the root sees no stop.
* S1: the parent's ``childrenStopState`` becomes ``confirmed`` only after the
  observed child (``child_observed``) is published. While that terminal is
  held the root child is already cancelled but the parent stays unconfirmed.

The provider service runs the fixed ``block_child_terminals`` fixture
entrypoint (``tools.recovery_work_fixture``), which holds one selected child
operation's terminal while a gate file exists. It changes no SQL or guard.
"""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime, timedelta
from inspect import unwrap
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Engine, text

from mycelial.capabilities import CapabilityDefinition
from mycelial.policy import definition_reference
from mycelial.services.pagination import DirectoryFilters
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_scheduling_postgres import owner
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    input_with_disclosure,
    request_with_disclosure,
)
from tests.integration.test_work_postgres import allocation_case as allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as disclosure_environment
from tests.integration.test_work_postgres import work_environment as work_environment
from tools.identity_fixture import write_private
from tools.recovery_delegation_fixture import delegation_call
from tools.recovery_work_fixture import set_child_block
from tools.replay_oracle_fixture import ReplayOracle, differences
from tools.service_fixture import start_service

# Capture enrollment is durable and bound to one authority database and custody.
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))

pytestmark = [
    pytest.mark.acceptance("A09", "A55", "A56", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CHILD_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed delegation, TLS PostgreSQL and child custody",
    ),
]

DELEGATING = {
    "acceptance": 120,
    "candidates": 3,
    "outstanding": 8,
    "capture_provider": True,
    "provider_acceptance_fault": "block_child_terminals",
}
# Long enough for several provider poll passes; a held terminal must stay held.
HOLD_SECONDS = 6.0


def _timestamp(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _policy(policies: Any, engine: Engine, operations: list[str]) -> None:
    """Allow echo for the given operations and internal sharing, as the delegation case does."""
    with engine.begin() as connection:
        current = connection.execute(
            text(
                "SELECT a.record FROM control.activation_slots s "
                "JOIN control.definition_activations a USING(activation_id) "
                "WHERE s.slot='policy'"
            )
        ).scalar_one()
    body = policies.read(current["definitionRef"])["body"]
    body.update(name="child-delegation-" + uuid4().hex)
    body["rules"] = [
        {
            "ruleId": "permit",
            "operations": operations,
            "when": {"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            "effect": "allow",
            "reasonCode": "owner_policy",
        },
        {
            "ruleId": "share",
            "operations": ["share.input"],
            "when": {
                "fact": "/data/classification",
                "op": "eq",
                "valueType": "string",
                "value": "internal",
            },
            "effect": "allow",
            "reasonCode": "owner_policy",
        },
    ]
    policies.register("policy", body, command_id=uuid4())
    policies.change("policy", definition_reference(body), current["revision"], command_id=uuid4())


def _root_provides_echo(e: WorkEnvironment) -> None:
    """Publish the same echo contract from the root so the provider can delegate to it."""
    base = e.disclosure.case[0]
    fixture = base.fixture
    body: dict[str, Any] = dict(e.contract.publication()["body"])
    body["providerAgentId"] = base.agent_settings.instance_id
    contract = CapabilityDefinition.from_body(rfc8785.dumps(body))
    manifest = fixture.directory / ("child-delegation-contract-" + uuid4().hex + ".json")
    write_private(
        manifest,
        json.dumps(
            {
                "version": 1,
                "capabilities": [
                    {
                        "publication": contract.publication(),
                        "availability": "available",
                        "suspended": False,
                    }
                ],
            }
        ),
    )
    root_settings = e.root_settings.model_copy(update={"work_contract_profile": str(manifest)})
    fixture.docker("stop", "--time", "1", base.service_container)
    base.service_container = start_service(
        fixture, root_settings, os.environ["MYCELIAL_SERVICE_IMAGE"]
    )
    e.root_settings = root_settings
    e.disclosure.policies.register(
        "capability", dict(contract.publication()["body"]), command_id=uuid4()
    )
    base.agent.publish_capability(contract, command_id=uuid4())
    advertised = base.agent.directory(
        filters=DirectoryFilters(agent_id=UUID(root_settings.instance_id))
    )["entries"][0]
    base.agent.publish_endpoint(
        UUID(root_settings.instance_id),
        root_settings.public_origin,
        [contract.publication()["contractRef"]],
        advertised["revision"],
        reported_at=_timestamp(datetime.now(UTC)),
        command_id=uuid4(),
    )
    _policy(e.policies, e.operator, ["work.accept", "work.request"])
    _policy(e.disclosure.policies, base.operator, ["work.accept"])


def _rows(engine: Engine, query: str, **values: Any) -> list[dict[str, Any]]:
    with engine.begin() as connection:
        return [dict(row) for row in connection.execute(text(query), values).mappings()]


def _relays(e: WorkEnvironment, family: str, subject: UUID) -> list[dict[str, Any]]:
    return _rows(
        e.operator,
        "SELECT change_id,capsule->'plan'->>'operation' AS operation,capsule->'after' AS after,"
        "terminal_receipt IS NOT NULL AS published FROM control.recovery_child_changes "
        "WHERE family=:family AND subject=:subject ORDER BY ordinal",
        family=family,
        subject=subject,
    )


def _parent_cancellation(e: WorkEnvironment, parent: UUID) -> dict[str, Any]:
    (row,) = _rows(
        e.operator,
        "SELECT record->'cancellation' AS cancellation,record->>'lifecycle' AS lifecycle "
        "FROM control.work_tasks WHERE task_id=:task",
        task=parent,
    )
    return {"lifecycle": row["lifecycle"], **row["cancellation"]}


def _root_task(e: WorkEnvironment, task_id: UUID) -> dict[str, Any]:
    (row,) = _rows(
        e.disclosure.case[0].operator,
        "SELECT record->>'lifecycle' AS lifecycle,"
        "record->'cancellation'->>'state' AS cancellation,"
        "record->'acceptedTerms'->>'completeBy' AS complete_by "
        "FROM control.work_tasks WHERE task_id=:task",
        task=task_id,
    )
    return row


def _wait(condition: Callable[[], bool], seconds: float, failure: str) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, failure
        time.sleep(0.2)


@pytest.mark.parametrize("authority_environment", ["child_delegation"], indirect=True)
@pytest.mark.parametrize("work_environment", [DELEGATING], indirect=True)
def test_child_binding_stop_intent_and_observation_are_published_before_use(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    base, _goals, _owner, _peer, _provider, goal = e.disclosure.case
    fixture = base.fixture
    # The parent must stay open through delegation, restart and stopping, so it
    # uses the composite profile's full 240 s completion bound.
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=240
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", decision
    parent_id = UUID(decision["taskRef"]["taskId"])
    delivery, input_permission = input_with_disclosure(e, e.client.task(parent_id))
    e.client.deliver(delivery, disclosure_receipt=input_permission)
    parent = e.client.task(parent_id)
    parent_complete_by = datetime.fromisoformat(parent["acceptedTerms"]["completeBy"])
    # Ticket 49: register a baseline here, to compare its replay with the final rows.
    fixture.docker("stop", "--time", "1", e.container)
    oracle = ReplayOracle(journal, fixture, e.settings, tmp_path)
    e.container = start_service(
        fixture,
        e.settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        work_acceptance_fault="block_child_terminals",
    )
    _root_provides_echo(e)
    local_owner = owner(e)
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.principals SET scopes=array_append(scopes,'owner:artifact:manage') "
                "WHERE principal_id=:id"
            ),
            {"id": local_owner.principal_id},
        )
    derived = delegation_call(
        fixture,
        e.container,
        {
            "operation": "derive",
            "principalId": str(local_owner.principal_id),
            "parentTaskId": str(parent_id),
            "contentId": str(uuid4()),
            "deleteBy": _timestamp(datetime.now(UTC) + timedelta(minutes=5)),
            "body": {
                "decisionMetadata": {"format": "json", "size": 10},
                "inputDelivery": {"mode": "deferred", "inputRequired": True},
                "constraints": {},
            },
        },
    )
    assert "contentId" in derived, derived

    def child_scope(**changes: str) -> dict[str, Any]:
        # Bind fresh original clocks for each new child operation; a driver run
        # spends 10-20 s on installed round trips, so clocks are never reused.
        now = datetime.now(UTC)
        return {
            "operation": "run",
            "scopeId": str(uuid4()),
            "goalId": goal["goalRef"]["goalId"],
            "operationId": str(uuid4()),
            "contentId": derived["contentId"],
            "parentTaskId": str(parent_id),
            "startedAt": now.isoformat(),
            "acceptBy": min(now + timedelta(seconds=60), parent_complete_by).isoformat(),
            "inputDueBy": min(now + timedelta(seconds=90), parent_complete_by).isoformat(),
            "completeBy": parent_complete_by.isoformat(),
        } | changes

    def late() -> dict[str, Any]:
        return child_scope(completeBy=(parent_complete_by + timedelta(seconds=30)).isoformat())

    attempts_query = "SELECT action_id,request_id FROM control.work_attempts"
    denied = {"error": "parent_task_authority_unavailable", "status": 403}

    # R4: a child can never extend the parent's deadline, also during custody outage.
    assert delegation_call(fixture, e.container, late()) == denied
    journal.pause_custodian()
    try:
        assert delegation_call(fixture, e.container, late()) == denied
        unavailable = delegation_call(fixture, e.container, child_scope())
    finally:
        journal.resume_custodian()
    assert unavailable.get("status") == 503, unavailable
    assert _rows(e.operator, attempts_query) == []
    assert all(row["operation"] != "child_bound" for row in _relays(e, "work_tasks", parent_id))
    child = child_scope()
    accepted = delegation_call(fixture, e.container, child)
    assert accepted.get("state") == "accepted", (
        accepted,
        _rows(e.operator, "SELECT record FROM control.work_attempts"),
        _rows(base.operator, "SELECT request_id::text,decision FROM control.work_requests"),
    )
    ((action, request),) = (
        (row["action_id"], row["request_id"]) for row in _rows(e.operator, attempts_query)
    )
    bound = [
        row for row in _relays(e, "work_tasks", parent_id) if row["operation"] == "child_bound"
    ]
    assert len(bound) == 1 and bound[0]["published"], bound
    binding = bound[0]["after"]
    (acceptance,) = _rows(
        e.operator,
        "SELECT transaction_id FROM control.recovery_work_acceptances WHERE task_id=:task",
        task=parent_id,
    )
    assert binding["parentAcceptanceTransactionId"] == str(acceptance["transaction_id"])
    assert binding["parentCompleteBy"] == parent["acceptedTerms"]["completeBy"]
    assert binding["childActionId"] == str(action) and binding["childRequestId"] == str(request)
    assert datetime.fromisoformat(binding["childCompleteBy"]) <= parent_complete_by
    child_task = UUID(accepted["taskRef"]["taskId"])
    assert datetime.fromisoformat(_root_task(e, child_task)["complete_by"]) <= parent_complete_by
    started = _relays(e, "work_attempts", action)
    assert [row["operation"] for row in started][:1] == ["attempt_started"]
    assert all(row["published"] for row in started)
    # After a provider restart the pinned binding still denies a later deadline.
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture,
        e.settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        work_acceptance_fault="block_child_terminals",
    )
    assert delegation_call(fixture, e.container, late()) == denied
    assert len(_rows(e.operator, attempts_query)) == 1
    assert [
        row["change_id"]
        for row in _relays(e, "work_tasks", parent_id)
        if row["operation"] == "child_bound"
    ] == [bound[0]["change_id"]]

    with closing(
        WorkerClient(
            e.settings.control_origin,
            UUID(e.settings.instance_id),
            e.policies.session,
            tls=fixture.tls,
        )
    ) as owner_tasks:
        # N5: hold the stop intent's terminal; the stop message must not leave.
        set_child_block(fixture, e.container, "child_stop_intent", True)
        withdrawals = "SELECT count(*) AS count FROM control.work_withdrawals"
        assert _rows(base.operator, withdrawals) == [{"count": 0}]
        owner_tasks.cancel(parent_id, owner_tasks.task(parent_id)["revision"], command_id=uuid4())

        def stop_relays() -> list[dict[str, Any]]:
            return [
                row
                for row in _relays(e, "work_attempts", action)
                if row["operation"] == "child_stop_intent"
            ]

        _wait(lambda: bool(stop_relays()), 30, "stop_intent_not_recorded")
        time.sleep(HOLD_SECONDS)
        held = stop_relays()
        assert len(held) == 1 and not held[0]["published"], held
        assert held[0]["after"]["stopKind"] == "work.withdraw"
        assert _rows(base.operator, withdrawals) == [{"count": 0}]
        assert _root_task(e, child_task)["cancellation"] == "none"
        assert _parent_cancellation(e, parent_id)["childrenStopState"] != "confirmed"

        # S1: hold the observed child's terminal; release the stop.
        set_child_block(fixture, e.container, "child_observed", True)
        set_child_block(fixture, e.container, "child_stop_intent", False)
        _wait(
            lambda: _root_task(e, child_task)["lifecycle"] == "cancelled",
            45,
            "root_child_not_cancelled",
        )
        assert _rows(base.operator, withdrawals) == [{"count": 1}]
        stops = stop_relays()
        assert [row["after"]["stopKind"] for row in stops] == ["work.withdraw", "task.cancel"]
        assert all(row["published"] for row in stops)

        def observed() -> list[dict[str, Any]]:
            return [
                row
                for row in _relays(e, "work_attempts", action)
                if row["operation"] == "child_observed"
            ]

        _wait(
            lambda: any(not row["published"] for row in observed()),
            30,
            "child_observation_not_recorded",
        )
        time.sleep(HOLD_SECONDS)
        pending = [row for row in observed() if not row["published"]]
        assert len(pending) == 1, observed()
        held_parent = _parent_cancellation(e, parent_id)
        assert held_parent["childrenStopState"] != "confirmed", held_parent
        assert held_parent["state"] != "confirmed", held_parent

        set_child_block(fixture, e.container, "child_observed", False)
        _wait(
            lambda: _parent_cancellation(e, parent_id)["childrenStopState"] == "confirmed",
            45,
            "parent_children_not_confirmed",
        )
        relays = _relays(e, "work_attempts", action)
        assert all(row["published"] for row in relays), relays
        finished = [
            row
            for row in relays
            if row["operation"] == "child_observed" and row["after"]["childState"] == "finished"
        ]
        assert finished and finished[-1]["after"]["childTaskId"] == str(child_task)
        assert finished[-1]["change_id"] != pending[0]["change_id"] or (
            pending[0]["after"]["childState"] == "finished"
        )
        view = owner_tasks.task(parent_id)
        assert view["lifecycle"] == "cancelled", view["cancellation"]
        assert view["cancellation"]["childrenStopState"] == "confirmed"
        assert len(stop_relays()) == 2
        assert _rows(base.operator, withdrawals) == [{"count": 1}]
    rows, replayed, _ = oracle.compare()
    found = differences(rows, replayed)
    # The parent task is equal in full: its child, its stop and the confirmed end.
    assert "work_tasks" not in found
    assert {name: found[name] for name in found if name.startswith("work_")} == {
        "work_attempts": {"record", "created_at", "history_delete_by"},
        "work_searches": {"record", "artifact_id", "name"},
        # The queue place of the cancelled parent has no budget record here, so it stays held.
        "work_capacity": {"revision", "pending"},
        "work_requests": {"reserved"},
    }
    ((sent, restored),) = (
        (row["record"], replayed[key]["record"])
        for key, row in rows.items()
        if key[0] == "work_attempts"
    )
    for name in ("claimId", "dispatchedAt", "childState", "childTaskRef", "rootReconciled"):
        assert restored[name] == sent[name], name
    # The last stop keeps its identity, so a repeat is the same message.
    assert restored["stopMessage"]["kind"] == sent["stopMessage"]["kind"] == "task.cancel"
    assert restored["stopMessage"]["messageId"] == sent["stopMessage"]["messageId"]
