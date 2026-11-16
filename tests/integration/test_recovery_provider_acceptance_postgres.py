"""Keep the provider's actual acceptance durable independently of its source database."""

from __future__ import annotations

import json
import os
import platform
import time
from contextlib import closing
from inspect import unwrap
from typing import Any
from uuid import UUID

import pytest
from sqlalchemy import text

from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_work_postgres import WorkEnvironment, request_with_disclosure
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_work_fixture import release_acceptance_boundary, wait_acceptance_boundary
from tools.service_fixture import start_service

allocation_case = _allocation_case
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A01", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_PROVIDER_ACCEPTANCE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires actual provider acceptance, disclosure, root accounting and custody",
    ),
]


def published_decision(e: WorkEnvironment, request: UUID) -> dict[str, Any]:
    """Wait only for pending acceptance/publication, without weakening final success."""
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            decision = e.client.request(request)
            if decision["decision"] != "pending":
                return decision
        except ServiceFault as error:
            if (error.code, error.status) != ("temporarily_unavailable", 503):
                raise
        time.sleep(0.1)
    raise AssertionError("provider_acceptance_not_published")


@pytest.mark.parametrize(
    "work_environment",
    [{"acceptance": 60, "candidates": 3, "capture_provider": True}],
    indirect=True,
)
def test_provider_acceptance_retains_original_task_before_acknowledgement(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    e.client.deliver(message, disclosure_receipt=permission)
    request = UUID(message["payload"]["requestId"])
    decision = published_decision(e, request)
    assert decision["decision"] == "accepted", decision
    view = e.client.task(UUID(decision["taskRef"]["taskId"]))
    assert view["executionObservation"]["state"] == "not_started"
    assert "input_missing" in view["waitReasons"]
    page = read_record_page(journal, after_sequence=0, limit=64)
    assert "records" in page, page
    records = page["records"]
    commits = [
        item
        for item in records
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "task_accepted"
    ]
    assert len(commits) == 1, "acknowledged provider acceptance has no independent task evidence"
    capsule = commits[0]["record"]["data"]
    assert capsule["requestId"] == str(request)
    assert capsule["requesterAgentId"] == message["senderAgentId"]
    assert capsule["taskRef"] == decision["taskRef"]
    assert capsule["acceptedAt"] == decision["decidedAt"]
    assert capsule["allocationId"] == message["payload"]["requestUnitRef"]["allocationId"]
    assert capsule["afterDecisionRevision"] == decision["revision"]
    journal.restart_custodian()
    assert e.client.request(request) == decision
    assert e.client.task(UUID(decision["taskRef"]["taskId"]))["taskRef"] == decision["taskRef"]
    assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    replay = read_restore_prefix(journal)
    assert replay["records"] == records
    assert replay["checkpoint"]["coverageScopes"] == []
    assert replay["checkpoint"]["baselineHash"] is replay["checkpoint"]["stateRoot"] is None


@pytest.mark.parametrize(
    ("point", "work_environment"),
    [
        (
            point,
            {
                "acceptance": 60,
                "candidates": 3,
                "capture_provider": True,
                "provider_acceptance_fault": point,
            },
        )
        for point in ("pause_after_intent", "pause_before_terminal")
    ],
    indirect=["work_environment"],
)
def test_pending_acceptance_preserves_authority_checks_and_publication_barriers(
    work_environment: WorkEnvironment,
    point: str,
) -> None:
    e = work_environment
    base, goals, owner, _, _, goal = e.disclosure.case
    fixture, journal = base.fixture, e.provider_journal
    assert journal is not None
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    request = UUID(message["payload"]["requestId"])
    assert e.client.deliver(message, disclosure_receipt=permission)["state"] == "recorded"
    boundary = wait_acceptance_boundary(fixture, e.container)
    assert boundary["point"] == point
    task = UUID(boundary["taskRef"]["taskId"])
    transaction = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert transaction["state"] == "pending" and transaction["terminalReceipt"] is None
    if point == "pause_after_intent":
        assert e.client.request(request)["decision"] == "pending"
        with pytest.raises(ServiceFault) as missing:
            e.client.task(task)
        assert (missing.value.code, missing.value.status) == ("not_found", 404)
        # This real owner activation must finish while custody is paused: no
        # source storage lock may be held across the external SDK boundary.
        current = next(
            item
            for item in e.policies.activations()["items"]
            if item["kind"] == "policy" and item["state"] == "active"
        )
        policy = e.policies.read(current["definitionRef"])["body"]
        from uuid import uuid4

        policy["name"] = "deny-after-task-intent-" + uuid4().hex
        policy["rules"][0]["effect"] = "deny"
        e.policies.register("policy", policy, command_id=uuid4())
        e.policies.change(
            "policy", definition_reference(policy), current["revision"], command_id=uuid4()
        )
    else:
        with pytest.raises(ServiceFault) as unavailable_request:
            e.client.request(request)
        assert (unavailable_request.value.code, unavailable_request.value.status) == (
            "temporarily_unavailable",
            503,
        )
        with pytest.raises(ServiceFault) as unavailable_task:
            e.client.task(task)
        assert (unavailable_task.value.code, unavailable_task.value.status) == (
            "temporarily_unavailable",
            503,
        )
        with closing(
            WorkerClient(
                e.settings.control_origin,
                UUID(e.settings.instance_id),
                e.policies.session,
                tls=fixture.tls,
            )
        ) as owner_tasks:
            with pytest.raises(ServiceFault) as unavailable_owner_task:
                owner_tasks.task(task)
            assert (unavailable_owner_task.value.code, unavailable_owner_task.value.status) == (
                "temporarily_unavailable",
                503,
            )
    release_acceptance_boundary(fixture, e.container)
    decision = published_decision(e, request)
    if point == "pause_after_intent":
        assert decision["decision"] == "declined", decision
        assert (
            journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])[
                "state"
            ]
            == "pending"
        )
    else:
        assert decision["decision"] == "accepted", decision
        assert decision["taskRef"] == boundary["taskRef"]
        assert e.client.task(task)["executionObservation"]["state"] == "not_started"
    assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 1
    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
    accepted = [item for item in records if item["record"]["data"].get("kind") == "task_accepted"]
    assert len(accepted) == (0 if point == "pause_after_intent" else 1)
    replay = read_restore_prefix(journal)
    assert replay["records"] == records and replay["checkpoint"]["coverageScopes"] == []
    assert replay["checkpoint"]["baselineHash"] is replay["checkpoint"]["stateRoot"] is None


@pytest.mark.parametrize(
    ("point", "work_environment"),
    [
        (
            point,
            {
                "acceptance": 60,
                "candidates": 3,
                "capture_provider": True,
                "provider_acceptance_fault": point,
            },
        )
        for point in ("after_intent", "before_terminal", "after_terminal")
    ],
    indirect=["work_environment"],
)
def test_source_exit_recovers_first_task_without_reaccepting_or_refunding(
    work_environment: WorkEnvironment,
    point: str,
) -> None:
    e = work_environment
    base, goals, owner, _, _, goal = e.disclosure.case
    fixture, journal = base.fixture, e.provider_journal
    assert journal is not None
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    request = UUID(message["payload"]["requestId"])
    try:
        assert e.client.deliver(message, disclosure_receipt=permission)["state"] == "recorded"
    except ServiceFault as error:
        # A lost HTTP reply is not evidence that its durable request was absent.
        assert (error.code, error.status) == ("temporarily_unavailable", 503)
    boundary = wait_acceptance_boundary(fixture, e.container)
    assert boundary["point"] == point
    deadline = time.monotonic() + 10
    while True:
        state = json.loads(fixture.docker("inspect", "--format", "{{json .State}}", e.container))
        if not state["Running"]:
            break
        assert time.monotonic() < deadline, "source_exit_not_observed"
        time.sleep(0.05)
    assert state["ExitCode"] == 8
    with e.operator.begin() as connection:
        original = connection.execute(
            text(
                "SELECT decision,task_id,reserved FROM control.work_requests "
                "WHERE requester_id=:sender AND request_id=:request"
            ),
            {"sender": UUID(message["senderAgentId"]), "request": request},
        ).one()
    assert original[2] is True
    if point == "after_intent":
        assert original[0]["decision"] == "pending" and original[1] is None
    else:
        assert original[0]["decision"] == "accepted"
        assert original[0]["taskRef"] == boundary["taskRef"]
    transaction = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert transaction["acceptance"]["taskRef"] == boundary["taskRef"]
    assert transaction["state"] == ("committed" if point == "after_terminal" else "pending")
    before_records = read_record_page(journal, after_sequence=0, limit=64)["records"]
    first_intents = [
        entry
        for entry in before_records
        if entry["record"]["data"].get("kind") == "task_acceptance_planned"
    ]
    assert len(first_intents) == 1
    journal.restart_custodian()
    e.container = start_service(
        fixture, e.settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    decision = published_decision(e, request)
    assert decision["decision"] == "accepted", decision
    assert decision["taskRef"] == boundary["taskRef"]
    if point != "after_intent":
        assert decision == original[0]
    assert (
        e.client.task(UUID(decision["taskRef"]["taskId"]))["executionObservation"]["state"]
        == "not_started"
    )
    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
    assert records[: len(before_records)] == before_records
    assert [
        entry
        for entry in records
        if entry["record"]["data"].get("kind") == "task_acceptance_planned"
    ] == first_intents
    commits = [entry for entry in records if entry["record"]["data"].get("kind") == "task_accepted"]
    assert len(commits) == 1
    assert commits[0]["record"]["data"]["taskRef"] == boundary["taskRef"]
    assert commits[0]["record"]["data"]["acceptedAt"] == decision["decidedAt"]
    assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 1
    replay = read_restore_prefix(journal)
    assert replay["records"] == records
    assert replay["checkpoint"]["coverageScopes"] == []
