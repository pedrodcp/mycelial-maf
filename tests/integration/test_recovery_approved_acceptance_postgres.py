"""Retain exact owner approval consumption atomically with provider task acceptance."""

from __future__ import annotations

import hashlib
import json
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
import rfc8785
from sqlalchemy import text

from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_recovery_relay_reclaim_postgres import SAVE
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
        os.environ.get("MYCELIAL_RECOVERY_APPROVED_ACCEPTANCE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real owner grant, provider acceptance and independent registered custody",
    ),
]


def granted_request(
    e: WorkEnvironment, *, grant_seconds: int | None = None
) -> tuple[dict[str, Any], UUID, dict[str, Any]]:
    """Create a genuine policy-required owner grant before any acceptance fault fires."""
    active = next(
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "policy" and item["state"] == "active"
    )
    policy = e.policies.read(active["definitionRef"])["body"]
    policy["name"] = "captured-approval-acceptance-" + uuid4().hex
    policy["rules"][0]["effect"] = "require_approval"
    e.policies.register("policy", policy, command_id=uuid4())
    e.policies.change(
        "policy", definition_reference(policy), active["revision"], command_id=uuid4()
    )
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=90, complete_seconds=180
    )
    request = UUID(message["payload"]["requestId"])
    e.client.deliver(message, disclosure_receipt=permission)
    deadline = time.monotonic() + 10
    while True:
        proposals = [
            item
            for item in e.approvals.approvals()["items"]
            if item["binding"]["operationKind"] == "work.accept"
        ]
        if proposals or time.monotonic() >= deadline:
            break
        time.sleep(0.1)
    assert len(proposals) == 1
    proposal = proposals[0]
    approval = UUID(proposal["approvalId"])
    granted = e.approvals.change(
        approval,
        proposal["revision"],
        command="grant",
        command_id=uuid4(),
        expires_at=(
            (datetime.now(UTC) + timedelta(seconds=grant_seconds))
            .isoformat()
            .replace("+00:00", "Z")
            if grant_seconds is not None
            else proposal["binding"]["authorityEndsAt"]
        ),
    )
    assert granted["state"] == "granted"
    return message, request, granted


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_approval": True,
            "custody_bytes": 64 * 1048576,
        }
    ],
    indirect=True,
)
def test_owner_approval_consumption_and_task_acceptance_share_independent_custody(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    _, request, granted = granted_request(e)
    approval = UUID(granted["approvalId"])
    deadline = time.monotonic() + 12
    while True:
        try:
            decision = e.client.request(request)
        except ServiceFault as error:
            # The provider can deny reads between acceptance SQL and terminal custody.
            if (error.code, error.status) != ("temporarily_unavailable", 503) or (
                time.monotonic() >= deadline
            ):
                raise
        else:
            if decision["decision"] != "pending" or time.monotonic() >= deadline:
                break
        time.sleep(0.1)
    observed = e.approvals.read(approval)
    assert observed["state"] in {"granted", "consumed"}, observed
    assert datetime.now(UTC) < datetime.fromisoformat(granted["expiresAt"])
    assert decision["decision"] == "accepted", (decision, observed["state"])
    assert observed["state"] == "consumed"
    assert observed["revision"] == granted["revision"] + 1
    view = e.client.task(UUID(decision["taskRef"]["taskId"]))
    assert view["executionObservation"]["state"] == "not_started"
    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
    commits = [
        item
        for item in records
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "approved_task_accepted"
    ]
    assert len(commits) == 1
    capsule = commits[0]["record"]["data"]
    assert commits[0]["record"]["scopes"] == ["action", "child"]
    assert capsule["taskRef"] == decision["taskRef"]
    assert capsule["acceptedAt"] == decision["decidedAt"]
    assert capsule["approval"]["approvalId"] == str(approval)
    assert capsule["approval"]["consumedAt"] == observed["consumedAt"]
    assert capsule["approval"]["beforeRevision"] == granted["revision"]
    assert capsule["approval"]["afterRevision"] == observed["revision"]
    assert (
        capsule["approval"]["beforeRecordSha256"]
        == hashlib.sha256(rfc8785.dumps(granted)).hexdigest()
    )
    assert (
        capsule["approval"]["afterRecordSha256"]
        == hashlib.sha256(rfc8785.dumps(observed)).hexdigest()
    )
    journal.restart_custodian()
    assert e.client.request(request) == decision
    assert e.approvals.read(approval) == observed
    assert read_record_page(journal, after_sequence=0, limit=64)["records"] == records
    replay = read_restore_prefix(journal)
    assert replay["records"] == records
    assert replay["checkpoint"]["coverageScopes"] == []


@pytest.mark.parametrize(
    ("point", "work_environment"),
    [
        (
            point,
            {
                "acceptance": 60,
                "candidates": 3,
                "capture_provider": True,
                "capture_provider_approval": True,
                "provider_acceptance_fault": point,
            },
        )
        for point in ("pause_after_intent", "before_terminal", "after_terminal")
    ],
    indirect=["work_environment"],
)
def test_grant_revocation_or_source_exit_preserves_exact_single_consumption(
    work_environment: WorkEnvironment, point: str
) -> None:
    e = work_environment
    base, goals, owner, _, _, goal = e.disclosure.case
    fixture, journal = base.fixture, e.provider_journal
    assert journal is not None
    message, request, granted = granted_request(
        e, grant_seconds=None if point == "pause_after_intent" else 30
    )
    approval = UUID(granted["approvalId"])
    boundary = wait_acceptance_boundary(fixture, e.container)
    assert boundary["point"] == point
    transaction = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert transaction["acceptance"]["approval"]["approvalId"] == str(approval)
    assert transaction["acceptance"]["taskRef"] == boundary["taskRef"]
    if point == "pause_after_intent":
        assert e.client.request(request)["decision"] == "pending"
        assert e.approvals.read(approval) == granted
        # This public command must finish while the external custody call is
        # paused, then the owning second pass must honor the real revocation.
        e.approvals.change(approval, granted["revision"], command="revoke", command_id=uuid4())
        release_acceptance_boundary(fixture, e.container)
        deadline = time.monotonic() + 12
        while True:
            decision = e.client.request(request)
            if decision["decision"] != "pending" or time.monotonic() >= deadline:
                break
            time.sleep(0.1)
        assert decision["decision"] == "declined"
        assert e.approvals.read(approval)["state"] == "revoked"
    else:
        deadline = time.monotonic() + 10
        while True:
            state = json.loads(
                fixture.docker("inspect", "--format", "{{json .State}}", e.container)
            )
            if not state["Running"]:
                break
            assert time.monotonic() < deadline, "source_exit_not_observed"
            time.sleep(0.05)
        assert state["ExitCode"] == 8
        with e.operator.begin() as connection:
            source = connection.execute(
                text(
                    "SELECT r.decision,a.record,a.consumed_claim_id,w.terminal_receipt "
                    "FROM control.work_requests r JOIN control.approvals a USING(approval_id) "
                    "JOIN control.recovery_work_acceptances w USING(requester_id,request_id) "
                    "WHERE r.requester_id=:sender AND r.request_id=:request"
                ),
                {"sender": UUID(message["senderAgentId"]), "request": request},
            ).one()
        assert source[0]["decision"] == "accepted"
        assert source[1]["state"] == "consumed"
        assert str(source[2]) == boundary["taskRef"]["taskId"]
        assert source[3] is None
        assert transaction["state"] == ("committed" if point == "after_terminal" else "pending")
        # Let the actual grant expire. Historical publication must preserve the
        # original spent grant and acceptance, without accepting another task.
        while datetime.now(UTC) < datetime.fromisoformat(granted["expiresAt"]):
            time.sleep(0.1)
        journal.restart_custodian()
        e.container = start_service(
            fixture, e.settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
        )
        deadline = time.monotonic() + 15
        while True:
            try:
                decision = e.client.request(request)
                break
            except ServiceFault as error:
                assert (error.code, error.status) == ("temporarily_unavailable", 503)
                assert time.monotonic() < deadline, "historical_acceptance_not_published"
                time.sleep(0.1)
        assert decision == source[0]
        assert e.approvals.read(approval) == source[1]
        assert e.client.task(UUID(boundary["taskRef"]["taskId"]))["taskRef"] == boundary["taskRef"]
        assert e.client.request(request) == decision
    records = read_record_page(journal, after_sequence=0, limit=64)["records"]
    intents = [r for r in records if r["record"]["data"].get("kind") == "task_acceptance_planned"]
    commits = [r for r in records if r["record"]["data"].get("kind") == "approved_task_accepted"]
    assert len(intents) == 1
    assert len(commits) == (0 if point == "pause_after_intent" else 1)
    with e.operator.begin() as connection:
        assert connection.execute(text("SELECT count(*) FROM control.work_tasks")).scalar_one() == (
            0 if point == "pause_after_intent" else 1
        )
    assert goals.read(owner, UUID(goal["goalRef"]["goalId"]))["workBudget"]["requestsUsed"] == 1
    replay = read_restore_prefix(journal)
    assert replay["records"] == records
    assert replay["checkpoint"]["coverageScopes"] == []


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_approval": True,
        }
    ],
    indirect=True,
)
def test_reclaim_replaces_the_acceptance_of_a_closed_task_with_its_marker(
    work_environment: WorkEnvironment,
) -> None:
    """The live service finishes a saved batch; each read then uses the marker (ticket 62)."""
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    _, request, granted = granted_request(e)

    def settled(read: Callable[[], dict[str, Any]], key: str, pending: str) -> dict[str, Any]:
        deadline = time.monotonic() + 20
        while True:
            try:
                value = read()
            except ServiceFault as error:
                assert (error.code, error.status) == ("temporarily_unavailable", 503)
            else:
                if value[key] != pending:
                    return value
            assert time.monotonic() < deadline, "expected_state_not_observed"
            time.sleep(0.1)

    decision = settled(lambda: e.client.request(request), "decision", "pending")
    assert decision["decision"] == "accepted"
    task = UUID(decision["taskRef"]["taskId"])

    def reclaim() -> tuple[int, dict[str, Any] | None, int]:
        """Save one batch, wait for the service to end it, and return what is left."""
        with e.operator.begin() as connection:
            before = connection.execute(
                text("SELECT control_bytes FROM control.storage_usage")
            ).scalar_one()
            row = connection.execute(
                text(
                    "SELECT transaction_id,terminal_receipt->>'recordHash' "
                    "FROM control.recovery_work_acceptances WHERE task_id=:task"
                ),
                {"task": task},
            ).one()
            connection.execute(
                SAVE,
                {
                    "kind": "work_acceptance",
                    "keys": [row[0]],
                    "hashes": [row[1]],
                    "operation": uuid4(),
                },
            )
        deadline = time.monotonic() + 20
        while True:
            with e.operator.begin() as connection:
                open_batch, left, facts, after = connection.execute(
                    text("""
                        SELECT (SELECT count(*) FROM control.recovery_relay_reclaim_batch),
                            (SELECT count(*) FROM control.recovery_work_acceptances),
                            (SELECT facts FROM control.recovery_relay_tombstones
                                WHERE relay_kind='work_acceptance' AND subject=:task),
                            (SELECT control_bytes FROM control.storage_usage)
                    """),
                    {"task": task},
                ).one()
            if not open_batch:
                return left, facts, before - after
            assert time.monotonic() < deadline, "saved_batch_not_finished"
            time.sleep(0.1)

    def charged() -> tuple[UUID | None, int]:
        """Return the principal that pays for the acceptance, and the requester's total."""
        with e.operator.begin() as connection:
            payer, total = connection.execute(
                text("""
                    SELECT (SELECT publisher_id FROM control.recovery_relay_charges
                            WHERE relay_kind='work_acceptance'),
                        (SELECT control_bytes FROM control.publication_usage
                            WHERE principal_id=:requester)
                """),
                {"requester": requester},
            ).one()
        return payer, int(total)

    with e.operator.begin() as connection:
        requester = connection.execute(
            text("""
                SELECT p.principal_id FROM control.principals p
                JOIN control.work_tasks t ON t.requester_id=p.agent_id WHERE t.task_id=:task
            """),
            {"task": task},
        ).scalar_one()
    assert charged()[0] == requester
    # An open task keeps its acceptance: the saved batch ends without a change.
    assert reclaim() == (1, None, 0)
    with closing(
        WorkerClient(
            e.settings.control_origin,
            UUID(e.settings.instance_id),
            e.policies.session,
            tls=fixture.tls,
        )
    ) as owner:
        owner.cancel(task, e.client.task(task)["revision"], command_id=uuid4())
    view = settled(lambda: e.client.task(task), "lifecycle", "open")
    assert view["lifecycle"] == "cancelled"
    held = charged()[1]
    left, facts, freed = reclaim()
    assert (left, freed) == (0, 24576 - 2048)
    assert charged() == (None, held - 24576)
    assert facts is not None and len(json.dumps(facts)) <= 512
    assert e.client.request(request) == decision
    assert e.client.task(task) == view
    # The marker still pins the approval that this task spent.
    with e.operator.begin() as connection:
        connection.exec_driver_sql("ALTER TABLE control.approvals DISABLE TRIGGER USER")
        connection.execute(
            text(
                "UPDATE control.approvals SET record=jsonb_set(record,'{revision}','99') "
                "WHERE approval_id=:id"
            ),
            {"id": UUID(granted["approvalId"])},
        )
        connection.exec_driver_sql("ALTER TABLE control.approvals ENABLE TRIGGER USER")
    with pytest.raises(ServiceFault) as changed:
        e.client.task(task)
    assert changed.value.status in {409, 503}
