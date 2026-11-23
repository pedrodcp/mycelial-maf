"""Retain first worker job/session/capacity authority before actual execution."""

from __future__ import annotations

import json
import os
import platform
import time
from contextlib import closing
from datetime import datetime
from inspect import unwrap
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.policy import definition_reference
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
from tools.recovery_authority_fixture import release_authority_publication
from tools.recovery_journal_fixture import PRODUCER_UID
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_worker_launch_fixture import (
    WorkerLaunchFault,
    release_launch_boundary,
    wait_launch_authority,
    wait_launch_boundary,
)
from tools.service_fixture import start_service

allocation_case = _allocation_case
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A01", "A52", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_WORKER_LAUNCH_INTEGRATION") != "1"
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
def test_first_worker_launch_retains_job_session_and_capacity_before_execution(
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
    launches = [
        item
        for item in records
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "worker_launch_claimed"
    ]
    assert len(launches) == 1, "actual worker ran without independently retained launch authority"
    capsule = launches[0]["record"]["data"]
    assert launches[0]["record"]["scopes"] == ["accounting", "session"]
    assert capsule["taskRef"] == decision["taskRef"]
    assert capsule["generation"] == 1
    assert capsule["initialJobState"] == "starting"
    assert capsule["executionState"] == "unknown"
    assert datetime.fromisoformat(capsule["completeBy"]) <= datetime.fromisoformat(
        task["acceptedTerms"]["completeBy"]
    )
    journal.restart_custodian()
    assert e.client.task(task_id)["lifecycle"] == "completed"
    # The live service keeps publishing retention records, so the prefix may
    # grow. A custodian restart never changes or loses an earlier record, and
    # adds no second worker_launch_claimed.
    current = all_records(journal)
    assert current[: len(records)] == records
    assert [
        item
        for item in current[len(records) :]
        if item["record"]["data"].get("kind") == "worker_launch_claimed"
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
def test_pending_limits_publication_blocks_eligible_worker_launch(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    registry = journal.read_registry()
    registry["registryRevision"] += 1
    for source in registry["authorities"][0]["sources"]:
        source["scopes"] = sorted(set(source["scopes"]) | {"revocation"})
        if source["role"] == "producer":
            source["revocationFamilies"] = ["membership_observations", "policy_activations"]
    journal.replace_registry(registry)

    settings, registration = install_worker(
        e,
        "echo",
        source=(
            "from pathlib import Path\n"
            "with Path('/tmp/worker-launch-observed').open('a') as output:\n"
            "    output.write('started\\n')\n"
            "from mycelial.worker_channel import JobChannel\n"
            "channel = JobChannel.connect()\nchannel.result(channel.input)\n"
        ),
    )
    current_limits = [
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "limits" and item["state"] == "active"
    ]
    assert len(current_limits) == 1
    previous = current_limits[0]
    limits = e.policies.read(previous["definitionRef"])["body"]
    limits["name"] = "worker-limits-" + uuid4().hex
    e.policies.register("limits", limits, command_id=uuid4())
    reference = definition_reference(limits)
    command = uuid4()

    # Accept the work and retain its input before enabling the authority fault.
    # The inactive handler keeps this task from launching during setup.
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted"
    task_id = UUID(decision["taskRef"]["taskId"])
    input_message, input_permission = input_with_disclosure(e, e.client.task(task_id))
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        authority_journal=journal,
        authority_publication_fault="limits",
        worker_launch_fault="pause_before_authority_check",
    )

    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    boundary = wait_launch_boundary(fixture, e.container)
    assert boundary == {"point": "pause_before_authority_check", "taskId": str(task_id)}

    try:
        with pytest.raises(ServiceFault) as pending_ack:
            e.policies.change("limits", reference, previous["revision"], command_id=command)
        assert (pending_ack.value.code, pending_ack.value.status) == (
            "temporarily_unavailable",
            503,
        )
        with e.operator.begin() as connection:
            pending = connection.execute(
                text(
                    "SELECT intent_receipt->>'transactionId' AS transaction_id,terminal_receipt "
                    "FROM control.recovery_authority_outbox WHERE topic='limits'"
                )
            ).one()
        assert pending.terminal_receipt is None
        transaction_id = pending.transaction_id
        assert (
            journal.sdk("transaction", role="reader", transactionId=transaction_id)["state"]
            == "pending"
        )
    finally:
        release_launch_boundary(fixture, e.container)
    assert wait_launch_authority(fixture, e.container) == {
        "taskId": str(task_id),
        "error": "journal_capture_pending",
        "status": 503,
    }
    with e.operator.begin() as connection:
        counts = connection.execute(
            text(
                "SELECT (SELECT count(*) FROM control.worker_jobs WHERE task_id=:task),"
                "(SELECT count(*) FROM control.recovery_worker_launches WHERE task_id=:task)"
            ),
            {"task": task_id},
        ).one()
        assert tuple(counts) == (0, 0)
    execution_marker = (
        "exec",
        "--user",
        f"{PRODUCER_UID}:{PRODUCER_UID}",
        e.container,
        "python",
        "-I",
        "-c",
        "from pathlib import Path\n"
        "marker = Path('/tmp/worker-launch-observed')\n"
        "print(marker.read_text().splitlines() if marker.exists() else [])",
    )
    assert fixture.docker(*execution_marker) == "[]"
    records = read_restore_prefix(journal)["records"]
    assert all(
        entry["record"]["data"].get("kind")
        not in {"worker_launch_planned", "worker_launch_claimed"}
        for entry in records
    )

    release_authority_publication(fixture, e.container)
    published = e.policies.change("limits", reference, previous["revision"], command_id=command)
    assert published["revision"] == previous["revision"] + 1
    assert journal.sdk("transaction", role="reader", transactionId=transaction_id)["state"] == (
        "committed"
    )
    deadline = time.monotonic() + 20
    while True:
        try:
            task = e.client.task(task_id)
        except ServiceFault as error:
            assert (error.code, error.status) == ("temporarily_unavailable", 503)
        else:
            if task["lifecycle"] == "completed":
                break
        assert time.monotonic() < deadline, "published_limits_worker_did_not_complete"
        time.sleep(0.1)
    assert task["executionObservation"]["state"] == "completed"
    assert fixture.docker(*execution_marker) == "['started']"
    launches = [
        entry["record"]["data"]
        for entry in read_restore_prefix(journal)["records"]
        if entry["record"]["data"].get("kind") == "worker_launch_claimed"
    ]
    assert len(launches) == 1
    assert launches[0]["taskRef"] == decision["taskRef"]


@pytest.mark.parametrize(
    ("point", "work_environment"),
    [
        (
            point,
            {
                "acceptance": 60,
                "candidates": 3,
                "capture_provider": True,
                "capture_provider_worker": True,
            },
        )
        for point in (
            "pause_after_intent",
            "pause_before_terminal",
            "before_terminal",
            "after_terminal",
        )
    ],
    indirect=["work_environment"],
)
def test_worker_launch_barrier_and_source_loss_never_replay_execution(
    work_environment: WorkEnvironment, point: WorkerLaunchFault
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, registration = install_worker(
        e,
        "echo",
        source=(
            "from pathlib import Path\n"
            "with Path('/tmp/worker-launch-observed').open('a') as output:\n"
            "    output.write('started\\n')\n"
            "from mycelial.worker_channel import JobChannel\n"
            "channel = JobChannel.connect()\nchannel.result(channel.input)\n"
        ),
    )
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        worker_launch_fault=point,
    )
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted"
    task = UUID(decision["taskRef"]["taskId"])
    input_message, input_permission = input_with_disclosure(e, e.client.task(task))
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    active = e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    boundary = wait_launch_boundary(fixture, e.container)
    assert boundary["point"] == point and boundary["taskRef"] == decision["taskRef"]
    transaction = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert transaction["launch"]["jobId"] == boundary["jobId"]
    assert transaction["launch"]["sessionId"] == boundary["sessionId"]
    assert transaction["state"] == ("committed" if point == "after_terminal" else "pending")
    if point.startswith("pause_"):
        # This marker is written by the actual installed worker's first statement,
        # independently of runtime state, API claims and custody observations.
        assert (
            fixture.docker(
                "exec",
                "--user",
                "10001:10001",
                e.container,
                "python",
                "-I",
                "-c",
                "from pathlib import Path; print(Path('/tmp/worker-launch-observed').exists())",
            ).strip()
            == "False"
        )
        if point == "pause_after_intent":
            assert e.client.task(task)["executionObservation"]["state"] == "not_started"
            # Completion under the real pause also proves no SQL lock crosses
            # the external custody call; revocation must win the final recheck.
            e.policies.change(
                "custom_handler",
                registration["handlerRef"],
                active["revision"],
                command="revoke",
                command_id=uuid4(),
            )
        else:
            with pytest.raises(ServiceFault) as pending:
                e.client.task(task)
            assert (pending.value.code, pending.value.status) == ("temporarily_unavailable", 503)
            with closing(
                WorkerClient(
                    settings.control_origin,
                    UUID(settings.instance_id),
                    e.policies.session,
                    tls=fixture.tls,
                )
            ) as owner:
                with pytest.raises(ServiceFault) as pending_owner:
                    owner.task(task)
                assert (pending_owner.value.code, pending_owner.value.status) == (
                    "temporarily_unavailable",
                    503,
                )
        with e.operator.begin() as connection:
            assert (
                connection.execute(text("SELECT count(*) FROM payload.worker_results")).scalar_one()
                == 0
            )
        release_launch_boundary(fixture, e.container)
        if point == "pause_after_intent":
            time.sleep(1)
            assert e.client.task(task)["executionObservation"]["state"] == "not_started"
        else:
            deadline = time.monotonic() + 20
            while True:
                try:
                    view = e.client.task(task)
                    if view["lifecycle"] == "completed":
                        break
                except ServiceFault as error:
                    assert (error.code, error.status) == ("temporarily_unavailable", 503)
                assert time.monotonic() < deadline, "published_worker_did_not_complete"
                time.sleep(0.1)
            assert (
                fixture.docker(
                    "exec",
                    "--user",
                    "10001:10001",
                    e.container,
                    "python",
                    "-I",
                    "-c",
                    "from pathlib import Path; "
                    "print(Path('/tmp/worker-launch-observed').read_text().splitlines())",
                )
                == "['started']"
            )
    else:
        deadline = time.monotonic() + 10
        while True:
            state = json.loads(
                fixture.docker("inspect", "--format", "{{json .State}}", e.container)
            )
            if not state["Running"]:
                break
            assert time.monotonic() < deadline, "worker_source_exit_not_observed"
            time.sleep(0.05)
        assert state["ExitCode"] == 8
        with e.operator.begin() as connection:
            original = connection.execute(
                text(
                    "SELECT j.job,j.session,r.terminal_receipt FROM control.worker_jobs j "
                    "JOIN control.recovery_worker_launches r USING(task_id,job_id) "
                    "WHERE j.task_id=:task"
                ),
                {"task": task},
            ).one()
            assert original[0]["state"] == "starting" and original[1]["state"] == "active"
            assert original[2] is None
            assert (
                connection.execute(text("SELECT count(*) FROM payload.worker_results")).scalar_one()
                == 0
            )
        journal.restart_custodian()
        e.container = start_service(
            fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
        )
        deadline = time.monotonic() + 20
        while True:
            try:
                view = e.client.task(task)
                if view.get("progress") == "recovering":
                    break
            except ServiceFault as error:
                assert (error.code, error.status) == ("temporarily_unavailable", 503)
            assert time.monotonic() < deadline, "historical_launch_not_published"
            time.sleep(0.1)
        assert view["executionObservation"]["state"] == "unknown"
        with e.operator.begin() as connection:
            recovered = connection.execute(
                text(
                    "SELECT job,session,session_active FROM control.worker_jobs WHERE task_id=:task"
                ),
                {"task": task},
            ).one()
            assert recovered[0]["jobId"] == original[0]["jobId"] == boundary["jobId"]
            assert recovered[0]["generation"] == original[0]["generation"] == 1
            assert recovered[0]["createdAt"] == original[0]["createdAt"]
            assert recovered[0]["completeBy"] == original[0]["completeBy"]
            assert recovered[0]["state"] == "lost"
            assert recovered[1]["sessionId"] == original[1]["sessionId"] == boundary["sessionId"]
            assert recovered[1]["state"] == "revoked" and recovered[2] is False
            assert (
                connection.execute(text("SELECT count(*) FROM payload.worker_results")).scalar_one()
                == 0
            )
        assert (
            fixture.docker(
                "exec",
                "--user",
                "10001:10001",
                e.container,
                "python",
                "-I",
                "-c",
                "from pathlib import Path; print(Path('/tmp/worker-launch-observed').exists())",
            ).strip()
            == "False"
        )
    with e.operator.begin() as connection:
        capacity = connection.execute(
            text("SELECT pending,running,return_reserved FROM control.work_capacity")
        ).one()
        count = connection.execute(text("SELECT count(*) FROM control.worker_jobs")).scalar_one()
    expected = (
        (1, 0, 0)
        if point == "pause_after_intent"
        else ((0, 0, 0) if point == "pause_before_terminal" else (0, 1, 1))
    )
    assert tuple(capacity) == expected
    assert count == (0 if point == "pause_after_intent" else 1)
    records = all_records(journal)
    intents = [r for r in records if r["record"]["data"].get("kind") == "worker_launch_planned"]
    terminals = [r for r in records if r["record"]["data"].get("kind") == "worker_launch_claimed"]
    assert len(intents) == 1
    assert len(terminals) == (0 if point == "pause_after_intent" else 1)
    if terminals:
        assert terminals[0]["record"]["data"]["jobId"] == boundary["jobId"]
        assert terminals[0]["record"]["data"]["sessionId"] == boundary["sessionId"]
    replay = read_restore_prefix(journal)
    assert replay["records"] == records and replay["checkpoint"]["coverageScopes"] == []
