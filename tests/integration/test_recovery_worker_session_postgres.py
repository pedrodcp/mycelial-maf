"""Capture replacement through the real installed supervisor API, never worker JSON."""

from __future__ import annotations

import json
import os
import platform
import time
from collections.abc import Callable
from inspect import unwrap
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.settings import ServiceFault, ServiceSettings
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
from tools.recovery_worker_session_fixture import (
    WorkerSessionMode,
    release_session_boundary,
    wait_session_driver,
)
from tools.service_fixture import start_service

allocation_case = _allocation_case
authority_environment = pytest.fixture(scope="function")(unwrap(_authority_environment))
disclosure_environment = _disclosure_environment
work_environment = _work_environment

pytestmark = [
    pytest.mark.acceptance("A01", "A52", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_WORKER_SESSION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real installed supervisor, bound sessions and independent custody",
    ),
]


def prepared_session_driver(
    e: WorkEnvironment,
    mode: WorkerSessionMode = "normal",
    *,
    source: str | None = None,
    accept_seconds: int = 60,
    input_seconds: int = 60,
    complete_seconds: int = 180,
    before_launch: Callable[[ServiceSettings, UUID], None] | None = None,
    accounting: bool = False,
) -> tuple[ServiceSettings, UUID]:
    """Use real HTTP admission/input, then the installed supervisor's public SDK.

    ``accounting`` also gives the driver the accounting profile, which an
    environment with ``capture_provider_accounting`` has enrolled.
    """
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, registration = install_worker(e, "echo", source=source)
    # The HTTP runtime has no installed worker catalog. Only the existing
    # supervisor compatibility driver will acquire and prepare the real job.
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    message, permission = request_with_disclosure(
        e,
        accept_seconds=accept_seconds,
        input_seconds=input_seconds,
        complete_seconds=complete_seconds,
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = published_decision(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", {
        "decision": decision["decision"],
        "decline": decision.get("decline"),
    }
    task = UUID(decision["taskRef"]["taskId"])
    input_message, input_permission = input_with_disclosure(e, e.client.task(task))
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    if before_launch is not None:
        before_launch(settings, task)
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        accounting_journal=journal if accounting else None,
        worker_session_task=task,
        worker_session_mode=mode,
    )
    return settings, task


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
def test_replacing_worker_session_retains_original_job_and_revokes_old_channel(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    _, task = prepared_session_driver(e)
    result = wait_session_driver(fixture, e.container)
    assert result.get("phase", "replace") == "replace", result
    assert result["status"] == "replaced", result
    assert result["oldRejected"] is result["newAuthorized"] is True
    assert result["previousGeneration"] == 1 and result["generation"] == 2
    assert result["sqlLeaseLive"] is True
    assert result["processLeaseDenial"] == "job_authority_unavailable"
    assert result["processLeaseLive"] is True
    assert result["sqlLeaseDenial"] == "job_authority_unavailable"
    records = all_records(journal)
    launches = [r for r in records if r["record"]["data"].get("kind") == "worker_launch_claimed"]
    replacements = [
        r for r in records if r["record"]["data"].get("kind") == "worker_session_replaced"
    ]
    assert len(launches) == len(replacements) == 1
    initial, replacement = launches[0], replacements[0]
    cap = replacement["record"]["data"]
    assert replacement["record"]["scopes"] == ["session"]
    assert cap["jobId"] == initial["record"]["data"]["jobId"] == result["jobId"]
    assert cap["previousRecordHash"] == initial["recordHash"]
    assert cap["beforeGeneration"] == 1 and cap["afterGeneration"] == 2
    with e.operator.begin() as connection:
        row = connection.execute(
            text("SELECT job,session FROM control.worker_jobs WHERE task_id=:id"), {"id": task}
        ).one()
        assert row[0]["createdAt"] == initial["record"]["data"]["createdAt"]
        assert row[0]["completeBy"] == initial["record"]["data"]["completeBy"]
        assert tuple(
            connection.execute(
                text("SELECT pending,running,return_reserved FROM control.work_capacity")
            ).one()
        ) == (0, 1, 1)
        assert (
            connection.execute(text("SELECT count(*) FROM payload.worker_results")).scalar_one()
            == 0
        )
    journal.restart_custodian()
    assert all_records(journal) == records
    replay = read_restore_prefix(journal)
    assert replay["records"] == records and replay["checkpoint"]["coverageScopes"] == []


@pytest.mark.parametrize(
    ("mode", "work_environment"),
    [
        (
            mode,
            {
                "acceptance": 60,
                "candidates": 3,
                "capture_provider": True,
                "capture_provider_worker": True,
            },
        )
        for mode in ("twice", "concurrent")
    ],
    indirect=["work_environment"],
)
def test_replacement_chain_and_concurrent_old_channel_keep_one_current_generation(
    work_environment: WorkEnvironment,
    mode: WorkerSessionMode,
) -> None:
    e = work_environment
    _, task = prepared_session_driver(e, mode)
    journal = e.provider_journal
    assert journal is not None
    result = wait_session_driver(e.disclosure.case[0].fixture, e.container)
    assert result["status"] == "replaced", result
    assert result["oldRejected"] is result["newAuthorized"] is True
    assert result["generation"] == (3 if mode == "twice" else 2)
    assert result["rejectedAttempts"] == (1 if mode == "concurrent" else 0)
    records = all_records(journal)
    launches = [r for r in records if r["record"]["data"].get("kind") == "worker_launch_claimed"]
    replacements = [
        r for r in records if r["record"]["data"].get("kind") == "worker_session_replaced"
    ]
    intents = [
        r
        for r in records
        if r["record"]["data"].get("kind") == "worker_session_replacement_planned"
    ]
    assert len(launches) == 1 and len(replacements) == len(intents) == (2 if mode == "twice" else 1)
    previous = launches[0]
    for generation, record in enumerate(replacements, start=2):
        cap = record["record"]["data"]
        assert cap["beforeGeneration"] == generation - 1 and cap["afterGeneration"] == generation
        assert cap["previousRecordHash"] == previous["recordHash"]
        assert cap["initialLaunchRecordHash"] == launches[0]["recordHash"]
        previous = record
    with e.operator.begin() as connection:
        row = connection.execute(
            text("SELECT job,session FROM control.worker_jobs WHERE task_id=:id"), {"id": task}
        ).one()
        assert row[0]["generation"] == row[1]["generation"] == result["generation"]
        assert row[1]["sessionId"] == replacements[-1]["record"]["data"]["nextSessionId"]
        assert row[0]["completeBy"] == launches[0]["record"]["data"]["completeBy"]
        assert tuple(
            connection.execute(
                text("SELECT pending,running,return_reserved FROM control.work_capacity")
            ).one()
        ) == (0, 1, 1)
        assert (
            connection.execute(text("SELECT count(*) FROM payload.worker_results")).scalar_one()
            == 0
        )
    journal.restart_custodian()
    replay = read_restore_prefix(journal)
    assert replay["records"] == records and replay["checkpoint"]["coverageScopes"] == []


@pytest.mark.parametrize(
    ("mode", "work_environment"),
    [
        (
            mode,
            {
                "acceptance": 60,
                "candidates": 3,
                "capture_provider": True,
                "capture_provider_worker": True,
            },
        )
        for mode in ("pause_before_terminal", "before_terminal", "after_terminal")
    ],
    indirect=["work_environment"],
)
def test_replacement_publication_barrier_and_source_loss_never_reissue_channel_or_job(
    work_environment: WorkEnvironment,
    mode: WorkerSessionMode,
) -> None:
    e = work_environment
    settings, task = prepared_session_driver(e, mode)
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["mode"] == mode and boundary["oldRejected"] is True
    assert boundary["beforeGeneration"] == 1 and boundary["afterGeneration"] == 2
    transaction = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert transaction["state"] == ("committed" if mode == "after_terminal" else "pending")
    assert transaction["replacement"]["nextSessionId"] == boundary["nextSessionId"]
    with e.operator.begin() as connection:
        initial = connection.execute(
            text(
                "SELECT j.job,j.session,j.session_active,s.terminal_receipt "
                "FROM control.worker_jobs j JOIN control.recovery_worker_sessions s USING(job_id) "
                "WHERE j.task_id=:task"
            ),
            {"task": task},
        ).one()
        assert initial[0]["generation"] == initial[1]["generation"] == 2
        assert initial[1]["sessionId"] == boundary["nextSessionId"]
        assert initial[2] is True and initial[3] is None
        assert tuple(
            connection.execute(
                text("SELECT pending,running,return_reserved FROM control.work_capacity")
            ).one()
        ) == (0, 1, 1)
        assert (
            connection.execute(text("SELECT count(*) FROM payload.worker_results")).scalar_one()
            == 0
        )
    if mode == "pause_before_terminal":
        assert not any(
            line.startswith("WORKER_SESSION_DRIVER_RESULT ")
            for line in fixture.docker("logs", e.container).splitlines()
        )
        release_session_boundary(fixture, e.container)
        result = wait_session_driver(fixture, e.container)
        assert result["status"] == "replaced" and result["generation"] == 2, result
        assert result["oldRejected"] is result["newAuthorized"] is True
    else:
        deadline = time.monotonic() + 10
        while True:
            state = json.loads(
                fixture.docker("inspect", "--format", "{{json .State}}", e.container)
            )
            if not state["Running"]:
                break
            assert time.monotonic() < deadline, "session_driver_exit_not_observed"
            time.sleep(0.05)
        assert state["ExitCode"] == 8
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
            assert time.monotonic() < deadline, "historical_replacement_not_published"
            time.sleep(0.1)
        assert view["executionObservation"]["state"] == "unknown"
        with e.operator.begin() as connection:
            recovered = connection.execute(
                text(
                    "SELECT job,session,session_active FROM control.worker_jobs WHERE task_id=:task"
                ),
                {"task": task},
            ).one()
            assert recovered[0]["jobId"] == initial[0]["jobId"] == boundary["jobId"]
            assert recovered[0]["generation"] == initial[0]["generation"] == 2
            assert recovered[0]["createdAt"] == initial[0]["createdAt"]
            assert recovered[0]["completeBy"] == initial[0]["completeBy"]
            assert recovered[0]["state"] == "lost" and recovered[1]["state"] == "revoked"
            assert recovered[1]["sessionId"] == initial[1]["sessionId"]
            assert recovered[2] is False
            assert tuple(
                connection.execute(
                    text("SELECT pending,running,return_reserved FROM control.work_capacity")
                ).one()
            ) == (0, 1, 1)
            assert (
                connection.execute(text("SELECT count(*) FROM payload.worker_results")).scalar_one()
                == 0
            )
    records = all_records(journal)
    assert (
        len(
            [
                r
                for r in records
                if r["record"]["data"].get("kind") == "worker_session_replacement_planned"
            ]
        )
        == 1
    )
    replacements = [
        r for r in records if r["record"]["data"].get("kind") == "worker_session_replaced"
    ]
    assert len(replacements) == 1
    assert replacements[0]["record"]["data"]["nextSessionId"] == boundary["nextSessionId"]
    replay = read_restore_prefix(journal)
    assert replay["records"] == records and replay["checkpoint"]["coverageScopes"] == []
