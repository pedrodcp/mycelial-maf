"""Provider negative decisions and cancellation keep independent child proof (ticket 46).

N3: a withdrawal tombstone and the delayed original request's withdrawn decision
are each published before a requester read returns them. S2/S3: requester
cancellation intent and its settlement are published before the task view
acknowledges them, and the task's bounded history stays authenticated.
"""

from __future__ import annotations

import os
import platform
import time
from datetime import UTC, datetime
from inspect import unwrap
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.recovery_child_change_types import provider_decision_subject
from tests.integration.test_scheduling_postgres import task
from tests.integration.test_work_postgres import WorkEnvironment, request_with_disclosure
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment

allocation_case = _allocation_case
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_CHILD_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires actual provider work, root accounting and child custody",
    ),
]


def _relays(e: WorkEnvironment, subject: UUID) -> list[dict[str, Any]]:
    with e.operator.begin() as connection:
        rows = connection.execute(
            text(
                "SELECT capsule->'plan'->>'operation' AS operation,capsule->'after' AS after,"
                "terminal_receipt IS NOT NULL AS published FROM control.recovery_child_changes "
                "WHERE family='work_tasks' AND subject=:subject ORDER BY ordinal"
            ),
            {"subject": subject},
        ).mappings()
        return [dict(row) for row in rows]


def _control(e: WorkEnvironment, kind: str, payload: dict[str, Any]) -> dict[str, Any]:
    base = e.disclosure.case[0]
    return {
        "protocolVersion": "1",
        "kind": kind,
        "messageId": str(uuid4()),
        "sentAt": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "networkId": e.settings.network_id,
        "senderAgentId": base.agent_settings.instance_id,
        "recipientAgentId": e.settings.instance_id,
        "payload": payload,
    }


@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 60, "candidates": 3, "outstanding": 8, "capture_provider": True}],
    indirect=True,
)
def test_withdrawn_decisions_are_published_before_a_read_returns_them(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=180)
    request = UUID(message["payload"]["requestId"])
    withdrawal = _control(e, "work.withdraw", {"requestId": str(request)})
    receipt = e.client.deliver(withdrawal)
    # An exact retry returns the same receipt and records no second change.
    assert e.client.deliver(withdrawal) == receipt
    assert e.client.request(request)["decision"] == "withdrawn"
    subject = provider_decision_subject(message["senderAgentId"], request)
    first = _relays(e, subject)
    assert [row["operation"] for row in first] == ["request_withdrawn"]
    assert first[0]["published"] and first[0]["after"]["withdrawalRecorded"] is True
    assert "message" not in first[0]["after"]
    e.client.deliver(message, disclosure_receipt=permission)
    assert e.client.request(request)["decision"] == "withdrawn"
    second = _relays(e, subject)
    assert [row["operation"] for row in second] == ["request_withdrawn", "request_withdrawn"]
    assert all(row["published"] for row in second)
    assert second[1]["after"]["messageSha256"] != second[0]["after"]["messageSha256"]


@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 60, "candidates": 3, "outstanding": 8, "capture_provider": True}],
    indirect=True,
)
def test_cancellation_intent_and_settlement_are_published_before_the_view(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    task_id = task(e, ready=False)
    original = e.client.task(task_id)
    e.client.deliver(_control(e, "task.cancel", {"taskRef": original["taskRef"]}))
    requested = _relays(e, task_id)
    assert requested[0]["operation"] == "task_cancel_requested" and requested[0]["published"]
    assert requested[0]["after"]["reason"] == "requester_cancelled"
    until = time.monotonic() + 8
    while True:
        stopped = e.client.task(task_id)
        if stopped["lifecycle"] == "cancelled" or time.monotonic() >= until:
            break
        time.sleep(0.2)
    assert stopped["lifecycle"] == "cancelled"
    settled = _relays(e, task_id)
    assert settled[-1]["operation"] == "task_cancel_settled"
    assert settled[-1]["after"]["cancellationState"] == "confirmed"
    assert settled[-1]["after"]["reason"] == "requester_cancelled"
    assert all(row["published"] for row in settled)
