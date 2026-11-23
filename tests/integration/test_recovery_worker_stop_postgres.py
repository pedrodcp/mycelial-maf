"""Independently retain genuine supervisor stopping before releasing work capacity."""

from __future__ import annotations

import json
import os
import platform
import time
from contextlib import closing
from inspect import unwrap
from uuid import UUID, uuid4

import pytest

from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_recovery_provider_acceptance_postgres import published_decision
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    input_with_disclosure,
    request_with_disclosure,
)
from tests.integration.test_work_postgres import allocation_case as _allocation_case
from tests.integration.test_work_postgres import authority_environment as _authority_environment
from tests.integration.test_work_postgres import disclosure_environment as _disclosure_environment
from tests.integration.test_work_postgres import work_environment as _work_environment
from tests.integration.test_workers_postgres import install_worker
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_worker_stop_fixture import (
    WorkerStopFault,
    release_stop_boundary,
    wait_stop_boundary,
)
from tools.service_fixture import start_service

allocation_case = _allocation_case
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A01", "A52", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_WORKER_STOP_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires a real owner-activated worker and independently registered custody",
    ),
]


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
        }
    ],
    indirect=True,
)
def test_worker_completion_retains_stop_and_capacity_release_before_acknowledgement(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    journal = e.provider_journal
    assert journal is not None
    settings, registration = install_worker(e, "echo")
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted"
    task_id = UUID(decision["taskRef"]["taskId"])
    task = e.client.task(task_id)
    input_message, input_permission = input_with_disclosure(e, task)
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    deadline = time.monotonic() + 20
    while True:
        try:
            task = e.client.task(task_id)
        except ServiceFault as error:
            assert (error.code, error.status) == ("temporarily_unavailable", 503)
            assert time.monotonic() < deadline, "worker_launch_not_published"
            time.sleep(0.1)
            continue
        if task["lifecycle"] != "open" or time.monotonic() >= deadline:
            break
        time.sleep(0.1)
    assert task["lifecycle"] == "completed", task
    assert task["executionObservation"]["state"] == "completed"
    records = all_records(journal)
    stopped = [
        item
        for item in records
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "worker_stopped"
    ]
    assert len(stopped) == 1, (
        "completed worker released capacity without independently retained stopping evidence"
    )
    capsule = stopped[0]["record"]["data"]
    assert capsule["taskRef"] == decision["taskRef"]
    assert capsule["executionState"] == "completed"
    assert capsule["generation"] == 1
    assert capsule["afterCapacity"]["running"] == capsule["beforeCapacity"]["running"] - 1
    assert (
        capsule["afterCapacity"]["returnReserved"]
        == capsule["beforeCapacity"]["returnReserved"] - 1
    )
    assert capsule["afterCapacity"]["pending"] == capsule["beforeCapacity"]["pending"]
    assert stopped[0]["record"]["scopes"] == ["accounting", "child", "session"]
    journal.restart_custodian()
    assert e.client.task(task_id)["lifecycle"] == "completed"
    # The live service keeps publishing retention records, so the prefix may
    # grow. A custodian restart never changes or loses an earlier record, and
    # adds no second worker_stopped.
    current = all_records(journal)
    assert current[: len(records)] == records
    assert [
        item
        for item in current[len(records) :]
        if item["record"]["data"].get("kind") == "worker_stopped"
    ] == []
    replay = read_restore_prefix(journal)
    assert replay["records"][: len(current)] == current
    assert replay["checkpoint"]["coverageScopes"] == []


@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
            "custody_bytes": 67108864,
        }
    ],
    indirect=True,
)
def test_pending_stop_publication_blocks_completion_and_capacity_reuse(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, registration = install_worker(e, "echo")
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        worker_stop_fault="pause_before_terminal",
    )
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    task_id = UUID(decision["taskRef"]["taskId"])
    input_message, input_permission = input_with_disclosure(e, e.client.task(task_id))
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    # A separate genuine request has all its original permission/deadline material
    # before the stop gate. The gate must not make released capacity reusable.
    next_message, next_permission = request_with_disclosure(
        e, accept_seconds=60, complete_seconds=150
    )
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    boundary = wait_stop_boundary(fixture, e.container)
    assert boundary["taskRef"] == decision["taskRef"]
    transaction = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert transaction["state"] == "pending"
    with pytest.raises(ServiceFault) as pending:
        e.client.task(task_id)
    assert (pending.value.code, pending.value.status) == ("temporarily_unavailable", 503)
    command_id = uuid4()
    with closing(
        WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
    ) as owner:
        with pytest.raises(ServiceFault) as pending_owner:
            owner.task(task_id)
        assert (pending_owner.value.code, pending_owner.value.status) == (
            "temporarily_unavailable",
            503,
        )
        with pytest.raises(ServiceFault) as command_pending:
            owner.cancel(task_id, boundary["taskRevision"], command_id=command_id)
        assert (command_pending.value.code, command_pending.value.status) == (
            "temporarily_unavailable",
            503,
        )
    with pytest.raises(ServiceFault) as capacity:
        e.client.deliver(next_message, disclosure_receipt=next_permission)
    assert (capacity.value.code, capacity.value.status) == ("temporarily_unavailable", 503)
    release_stop_boundary(fixture, e.container)
    deadline = time.monotonic() + 20
    while True:
        try:
            task = e.client.task(task_id)
            if task["lifecycle"] == "completed":
                break
        except ServiceFault as error:
            assert (error.code, error.status) == ("temporarily_unavailable", 503)
        assert time.monotonic() < deadline, "worker_stop_not_published"
        time.sleep(0.1)
    assert (
        journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])["state"]
        == "committed"
    )
    assert e.client.deliver(next_message, disclosure_receipt=next_permission)["state"] == "recorded"
    with closing(
        WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
    ) as owner:
        assert (
            owner.cancel(task_id, boundary["taskRevision"], command_id=command_id)["lifecycle"]
            == "completed"
        )


@pytest.mark.parametrize("point", ["before_terminal", "after_terminal"])
@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
        }
    ],
    indirect=True,
)
def test_source_loss_republishes_original_stop_without_reexecution_or_double_release(
    work_environment: WorkEnvironment,
    point: WorkerStopFault,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, registration = install_worker(
        e,
        "echo",
        source=(
            "from pathlib import Path\nPath('/tmp/worker-stop-observed').write_text('started')\n"
            "from mycelial.worker_channel import JobChannel\n"
            "channel=JobChannel.connect()\nchannel.result(channel.input)\n"
        ),
    )
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        worker_stop_fault=point,
    )
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    task_id = UUID(decision["taskRef"]["taskId"])
    input_message, input_permission = input_with_disclosure(e, e.client.task(task_id))
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    boundary = wait_stop_boundary(fixture, e.container)
    assert boundary["point"] == point and boundary["taskRef"] == decision["taskRef"]
    deadline = time.monotonic() + 10
    while True:
        state = json.loads(fixture.docker("inspect", "--format", "{{json .State}}", e.container))
        if not state["Running"]:
            break
        assert time.monotonic() < deadline, "worker_stop_source_exit_not_observed"
        time.sleep(0.05)
    assert state["ExitCode"] == 8
    original = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert original["state"] == ("committed" if point == "after_terminal" else "pending")
    journal.restart_custodian()
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    deadline = time.monotonic() + 20
    while True:
        try:
            task = e.client.task(task_id)
            if task["lifecycle"] == "completed":
                break
        except ServiceFault as error:
            assert (error.code, error.status) == ("temporarily_unavailable", 503)
        assert time.monotonic() < deadline, "historical_worker_stop_not_published"
        time.sleep(0.1)
    assert task["taskRef"] == decision["taskRef"]
    assert task["executionObservation"]["state"] == "completed"
    assert task["acceptedTerms"] == decision["acceptedTerms"]
    records = all_records(journal)
    stops = [
        item
        for item in records
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "worker_stopped"
    ]
    assert len(stops) == 1
    cap = stops[0]["record"]["data"]
    assert cap["jobId"] == boundary["jobId"] and cap["sessionId"] == boundary["sessionId"]
    assert cap["generation"] == 1 and task["resultRef"]["artifactId"] == cap["resultId"]
    current = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert current["state"] == "committed"
    assert current["intentReceipt"] == original["intentReceipt"]
    if point == "after_terminal":
        assert current == original
    with closing(
        WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
    ) as owner:
        capacity = owner.capacity()
        assert (
            capacity["pendingUsed"],
            capacity["runningUsed"],
            capacity["returnReservations"],
        ) == (0, 0, 0)
    # This is a fresh source tmpfs. A second process launch would recreate the
    # marker; historical relay publication must not invoke the installed worker.
    assert (
        fixture.docker(
            "exec",
            "--user",
            "10001:10001",
            e.container,
            "python",
            "-I",
            "-c",
            "from pathlib import Path; print(Path('/tmp/worker-stop-observed').exists())",
        ).strip()
        == "False"
    )
    replay = read_restore_prefix(journal)
    assert replay["records"] == records and replay["checkpoint"]["coverageScopes"] == []
