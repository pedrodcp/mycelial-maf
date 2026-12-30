"""Lose the answer of a stop message that an agent sent (ticket 48 Q3, Q4, X5; ticket 63).

The sending service runs the fixed ``lose_stop_replies`` entrypoint of
``tools.recovery_work_fixture``: the stop message leaves over real HTTPS, the other
agent records it and answers, and then the sender does not get the answer. A lost
answer must settle nothing, and each repeat must be the same message.
"""

from __future__ import annotations

import os
import platform
import time
from collections.abc import Callable
from contextlib import closing
from datetime import UTC, datetime, timedelta
from inspect import unwrap
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, text

from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_recovery_child_delegation_postgres import (
    DELEGATING,
    _parent_cancellation,
    _relays,
    _root_provides_echo,
    _root_task,
    _rows,
    _timestamp,
)
from tests.integration.test_recovery_child_goal_work_postgres import (
    CAPTURED,
    _change,
    _dispatch,
    _root,
)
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
from tools.recovery_delegation_fixture import delegation_call
from tools.recovery_work_fixture import AnsweredStop, allow_stop_replies, answered_stops
from tools.service_fixture import ServiceFixture, start_service

# Capture enrollment is durable and bound to one authority database and custody.
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))

pytestmark = [
    pytest.mark.acceptance("A09", "A55", "A56", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_DELIVERY_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires installed services, real OAuth peers, TLS PostgreSQL, and custody",
    ),
]


def _wait(condition: Callable[[], bool], seconds: float, failure: str) -> None:
    deadline = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < deadline, failure
        time.sleep(0.2)


def _receipts(engine: Engine, stops: list[AnsweredStop]) -> list[str]:
    """Return the receipt rows that the other agent holds for these messages."""
    with engine.begin() as connection:
        return [
            str(row)
            for row in connection.execute(
                text(
                    "SELECT receipt_id FROM control.inbox WHERE channel='message' "
                    "AND external_id=ANY(:messages)"
                ),
                {"messages": sorted({stop.message_id for stop in stops})},
            ).scalars()
        ]


def _repeated(fixture: ServiceFixture, container: str, seconds: float) -> list[AnsweredStop]:
    """Wait until the sender repeated its stop message and lost each answer."""
    _wait(
        lambda: len(answered_stops(fixture, container)) >= 2, seconds, "stop_message_not_repeated"
    )
    stops = answered_stops(fixture, container)
    assert all(stop.lost and stop.kind == "work.withdraw" for stop in stops), stops
    # One message and one receipt, although it left more than one time.
    assert len({(stop.message_id, stop.receipt_id) for stop in stops}) == 1, stops
    return stops


@pytest.mark.parametrize("authority_environment", ["delivery_child_stop"], indirect=True)
@pytest.mark.parametrize(
    "work_environment",
    [DELEGATING | {"provider_acceptance_fault": "lose_stop_replies"}],
    indirect=True,
)
def test_q3_a_lost_answer_to_a_child_stop_keeps_the_child_state(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base, _goals, _owner, _peer, _provider, goal = e.disclosure.case
    fixture = base.fixture
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=240
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", decision
    parent = UUID(decision["taskRef"]["taskId"])
    delivery, input_permission = input_with_disclosure(e, e.client.task(parent))
    e.client.deliver(delivery, disclosure_receipt=input_permission)
    complete_by = e.client.task(parent)["acceptedTerms"]["completeBy"]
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
    now = datetime.now(UTC)
    derived = delegation_call(
        fixture,
        e.container,
        {
            "operation": "derive",
            "principalId": str(local_owner.principal_id),
            "parentTaskId": str(parent),
            "contentId": str(uuid4()),
            "deleteBy": _timestamp(now + timedelta(minutes=5)),
            "body": {
                "decisionMetadata": {"format": "json", "size": 10},
                "inputDelivery": {"mode": "deferred", "inputRequired": True},
                "constraints": {},
            },
        },
    )
    now, end = datetime.now(UTC), datetime.fromisoformat(complete_by)
    accepted = delegation_call(
        fixture,
        e.container,
        {
            "operation": "run",
            "scopeId": str(uuid4()),
            "goalId": goal["goalRef"]["goalId"],
            "operationId": str(uuid4()),
            "contentId": derived["contentId"],
            "parentTaskId": str(parent),
            "startedAt": now.isoformat(),
            "acceptBy": min(now + timedelta(seconds=60), end).isoformat(),
            "inputDueBy": min(now + timedelta(seconds=90), end).isoformat(),
            "completeBy": end.isoformat(),
        },
    )
    assert accepted.get("state") == "accepted", accepted
    child = UUID(accepted["taskRef"]["taskId"])
    [found] = _rows(e.operator, "SELECT action_id FROM control.work_attempts")
    action = found["action_id"]

    def record() -> dict[str, Any]:
        [row] = _rows(e.operator, "SELECT record FROM control.work_attempts")
        return dict(row["record"])

    before = record()
    with closing(
        WorkerClient(
            e.settings.control_origin,
            UUID(e.settings.instance_id),
            e.policies.session,
            tls=fixture.tls,
        )
    ) as tasks:
        tasks.cancel(parent, tasks.task(parent)["revision"], command_id=uuid4())
        lost = _repeated(fixture, e.container, 60)
        # The other agent has the stop, but this agent learned nothing.
        assert _receipts(base.operator, lost) == [lost[0].receipt_id]
        after = record()
        assert after["stopMessage"]["messageId"] == lost[0].message_id
        assert after.get("childState") == before.get("childState")
        assert _parent_cancellation(e, parent)["childrenStopState"] != "confirmed"
        operations = [row["operation"] for row in _relays(e, "work_attempts", action)]
        assert operations.count("child_stop_intent") == 1
        # When answers arrive, the task of the child is stopped with a message of its own.
        allow_stop_replies(fixture, e.container)
        _wait(
            lambda: _parent_cancellation(e, parent)["childrenStopState"] == "confirmed",
            60,
            "parent_children_not_confirmed",
        )
    assert record()["childState"] == "finished"
    assert _root_task(e, child)["lifecycle"] == "cancelled"
    stops = answered_stops(fixture, e.container)
    assert {stop.kind for stop in stops} == {"work.withdraw", "task.cancel"}
    # Each message has one receipt, also after all repeats.
    assert sorted(_receipts(base.operator, stops)) == sorted({stop.receipt_id for stop in stops})
    assert len({stop.message_id for stop in stops}) == 2


@pytest.mark.parametrize("authority_environment", ["delivery_goal_stop"], indirect=True)
@pytest.mark.parametrize("work_environment", [CAPTURED], indirect=True)
def test_q4_a_lost_answer_to_a_goal_stop_confirms_nothing(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    base, fixture = e.disclosure.case[0], e.disclosure.case[0].fixture
    fixture.docker("stop", "--time", "1", base.service_container)
    base.service_container = start_service(
        fixture,
        e.root_settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=e.recovery_journal,
        work_acceptance_fault="lose_stop_replies",
    )
    root = _root(e, effect="allow")

    def work() -> dict[str, Any]:
        [row] = _rows(base.operator, "SELECT record FROM control.goal_work")
        return dict(row["record"])

    try:
        sent = _dispatch(e, root, plan=True)
        assert sent.get("state") in {"uncertain", "accepted"}, sent
        try:
            _change(root, "cancel")
        except ServiceFault as error:
            # The owner's stop is stored, and only its answer to the owner is late.
            assert error.status == 503
        lost = _repeated(fixture, base.service_container, 60)
        assert _receipts(e.operator, lost) == [lost[0].receipt_id]
        assert work()["withdrawalState"] == "requested"
        assert work()["cancellationState"] != "confirmed"
        allow_stop_replies(fixture, base.service_container)
        _wait(lambda: work()["cancellationState"] == "confirmed", 60, "goal_stop_not_confirmed")
        stops = answered_stops(fixture, base.service_container)
        messages = {stop.message_id for stop in stops}
        assert sorted(_receipts(e.operator, stops)) == sorted({stop.receipt_id for stop in stops})
        assert lost[0].message_id in messages and len(messages) <= 2
    finally:
        root.client.close()
        root.credentials.close()
