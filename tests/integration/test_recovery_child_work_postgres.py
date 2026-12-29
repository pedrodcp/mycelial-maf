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
from collections.abc import Callable
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from inspect import unwrap
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.policy import definition_reference
from mycelial.services.recovery_child_change_types import provider_decision_subject
from mycelial.services.settings import ServiceFault
from tests.integration.test_recovery_delivery_receive_postgres import _allow_delivery
from tests.integration.test_scheduling_postgres import task
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    request_with_disclosure,
    wait_available,
)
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
    cancel = _control(e, "task.cancel", {"taskRef": original["taskRef"]})
    # While another record waits for its proof, the service answers 503. The requester
    # then sends the same message again.
    wait_available(lambda: e.client.deliver(cancel))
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


def _require_approval(e: WorkEnvironment) -> None:
    """Keep each new request pending until the receiving owner approves it."""
    current = next(
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "policy" and item["state"] == "active"
    )
    policy = e.policies.read(current["definitionRef"])["body"]
    policy.update(name="approve-" + uuid4().hex)
    policy["rules"][0]["effect"] = "require_approval"
    e.policies.register("policy", policy, command_id=uuid4())
    e.policies.change(
        "policy", definition_reference(policy), current["revision"], command_id=uuid4()
    )


def _allow_inline_input(e: WorkEnvironment) -> None:
    """Let the original owner release the input with the request, so none is missing."""
    current = e.source_policy
    policy = e.disclosure.policies.read(current["definitionRef"])["body"]
    policy.update(name="inline-" + uuid4().hex, allowInlineInput=True)
    e.disclosure.policies.register("policy", policy, command_id=uuid4())
    e.disclosure.policies.change(
        "policy", definition_reference(policy), current["revision"], command_id=uuid4()
    )


def _eventually[T](call: Callable[[], T], seconds: float = 20) -> T:
    """Retry only the short refusal while an earlier change is still being published."""
    until = time.monotonic() + seconds
    while True:
        try:
            return call()
        except ServiceFault as error:
            assert error.status == 503 and time.monotonic() < until, error
            time.sleep(0.5)


def _published(
    e: WorkEnvironment, subject: UUID, seconds: float, *, busy_from: datetime | None = None
) -> list[dict[str, Any]]:
    """Read only SQL while waiting, so the unattended loop finds the deadline itself.

    From ``busy_from``, a few unrelated messages charge storage while the deadline passes.
    """
    until, sent = time.monotonic() + seconds, 0
    while not (relays := _relays(e, subject)) or not all(row["published"] for row in relays):
        assert time.monotonic() < until, relays
        if busy_from is not None and datetime.now(UTC) >= busy_from and sent < 20:
            sent += 1
            # A refusal is a retry for the sender. Only the final state matters here.
            with suppress(ServiceFault):
                e.client.deliver(_control(e, "work.withdraw", {"requestId": str(uuid4())}))
        else:
            time.sleep(0.5)
    return relays


@pytest.mark.parametrize("expiry", ["input_missing", "deadline_elapsed", "never_decided"])
@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "outstanding": 8,
            "capture_provider": True,
            "capture_provider_accounting": True,
        }
    ],
    indirect=True,
)
def test_unattended_expiry_does_not_refuse_later_messages(
    work_environment: WorkEnvironment, expiry: str
) -> None:
    """Ticket 64: an unattended expiry owns its storage charge and leaves no gap."""
    e = work_environment
    assert e.provider_journal is not None
    _allow_delivery(e.provider_journal)
    if expiry == "never_decided":
        _require_approval(e)
    if expiry == "deadline_elapsed":
        _allow_inline_input(e)
    message, permission = request_with_disclosure(
        e,
        accept_seconds=30,
        complete_seconds=75 if expiry == "deadline_elapsed" else 180,
        inline=expiry == "deadline_elapsed",
    )
    e.client.deliver(message, disclosure_receipt=permission)
    request = UUID(message["payload"]["requestId"])
    if expiry == "never_decided":
        assert e.client.request(request)["decision"] == "pending"
        subject = provider_decision_subject(message["senderAgentId"], request)
        operation = "provider_decision_closed"
    else:
        until = time.monotonic() + 30
        while (view := _eventually(lambda: e.client.request(request)))["decision"] == "pending":
            assert time.monotonic() < until, view
            time.sleep(0.2)
        assert view["decision"] == "accepted", view
        subject = UUID(view["taskRef"]["taskId"])
        operation = "task_cancel_requested"
    busy_from = None
    if expiry == "deadline_elapsed":
        due = datetime.fromisoformat(message["payload"]["completeBy"])
        busy_from = due - timedelta(seconds=1)
    relays = _published(e, subject, 120, busy_from=busy_from)
    assert relays[0]["operation"] == operation
    with e.operator.begin() as connection:
        if expiry == "never_decided":
            decision = connection.execute(
                text("SELECT decision FROM control.work_requests WHERE request_id=:id"),
                {"id": request},
            ).scalar_one()
            assert decision["decision"] == "expired", decision
        else:
            record = connection.execute(
                text("SELECT record FROM control.work_tasks WHERE task_id=:id"), {"id": subject}
            ).scalar_one()
            assert (record["lifecycle"], record["outcomeReason"]) == ("expired", expiry)
        gaps = connection.execute(
            text("SELECT family,first_change_id FROM control.recovery_accounting_gaps")
        ).all()
    assert gaps == []

    # Repeat the same steps, not a new request: each new request uses one more unit.
    later, granted = request_with_disclosure(
        e, accept_seconds=30, complete_seconds=180, patient=True
    )
    receipt = _eventually(lambda: e.client.deliver(later, disclosure_receipt=granted))
    assert UUID(receipt["receiptId"])
