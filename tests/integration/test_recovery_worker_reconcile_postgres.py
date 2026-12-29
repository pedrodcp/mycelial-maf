"""Retain original lost-job stopping before trusted reconciliation releases capacity."""

from __future__ import annotations

import json
import os
import platform
import time
from contextlib import closing
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.database import create_pool
from mycelial.services.recovery_gap_closure import closable_gaps, close_gaps
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_recovery_worker_session_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_recovery_worker_session_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_recovery_worker_session_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_recovery_worker_session_postgres import prepared_session_driver
from tests.integration.test_recovery_worker_session_postgres import (
    work_environment as work_environment,
)
from tests.integration.test_work_postgres import WorkEnvironment, request_with_disclosure
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_worker_session_fixture import (
    WorkerSessionMode,
    release_session_boundary,
    wait_session_driver,
)
from tools.service_fixture import start_service

RECONCILE_WORKER_SOURCE = (
    "from pathlib import Path\nPath('/tmp/worker-reconcile-observed').write_text('started')\n"
    "from mycelial.worker_channel import JobChannel\n"
    "channel=JobChannel.connect()\nchannel.result(channel.input)\n"
)

pytestmark = [
    pytest.mark.acceptance("A01", "A52", "A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_WORKER_RECONCILE_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires genuine interrupted-job supervisor reconciliation and independent custody",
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
@pytest.mark.parametrize(
    "mode", ["reconcile_stopped", "reconcile_lost_reply", "reconcile_after_deadline"]
)
def test_reconciled_stop_preserves_original_job_and_one_pending_place_without_replay(
    work_environment: WorkEnvironment,
    mode: WorkerSessionMode,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task_id = prepared_session_driver(
        e,
        mode,
        source=RECONCILE_WORKER_SOURCE,
        # The captured request, input and launch can take over 45 seconds.
        accept_seconds=60,
        input_seconds=75 if mode == "reconcile_after_deadline" else 60,
        complete_seconds=100 if mode == "reconcile_after_deadline" else 180,
    )
    # After its worker exits, the driver waits for the original deadline.
    result = wait_session_driver(
        fixture, e.container, seconds=110 if mode == "reconcile_after_deadline" else 45
    )
    assert result["status"] == "reconciled", result
    assert result["observedExecution"] == "completed" and result["oldChannelStatus"] == 403
    assert result["lostReply"] is (mode == "reconcile_lost_reply")
    assert result["sameIntentOnRetry"] is (mode == "reconcile_lost_reply")
    records = all_records(journal)
    stops = [
        record
        for record in records
        if record["record"]["phase"] == "commit"
        and record["record"]["data"].get("kind") == "worker_stop_reconciled"
    ]
    assert len(stops) == 1, (
        "trusted reconciliation released a lost job without independently retained stop evidence"
    )
    cap = stops[0]["record"]["data"]
    assert cap["jobId"] == result["jobId"] and cap["generation"] == 1
    assert cap["taskRef"] == {"agentId": settings.instance_id, "taskId": str(task_id)}
    assert cap["beforeJobState"] == "lost" and cap["beforeSessionState"] == "revoked"
    assert cap["executionState"] == "stopped" and cap["outputSha256"] is None
    assert cap["returnPending"] is (mode != "reconcile_after_deadline")
    assert tuple(
        cap["beforeCapacity"][key] for key in ("pending", "running", "returnReserved")
    ) == (
        0,
        1,
        1,
    )
    expected_capacity = (0, 0, 0) if mode == "reconcile_after_deadline" else (1, 0, 0)
    assert (
        tuple(cap["afterCapacity"][key] for key in ("pending", "running", "returnReserved"))
        == expected_capacity
    )
    assert stops[0]["record"]["scopes"] == ["accounting", "child", "session"]
    journal.restart_custodian()
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    view = e.client.task(task_id)
    if mode == "reconcile_after_deadline":
        assert view["lifecycle"] == "expired"
        assert view["outcomeReason"] in {"deadline_elapsed", "content_expired"}
    else:
        assert view["lifecycle"] == "open" and view["progress"] == "recovering"
    assert view["executionObservation"]["state"] == "stopped" and "resultRef" not in view
    assert view["acceptedTerms"]["completeBy"] == cap["taskCompleteBy"]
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
        ) == expected_capacity
        decision = owner.recovery(task_id)
        assert decision["decisionId"] == cap["recoveryDecisionId"]
        assert (decision["mode"], decision["safetyBasis"]) == ("wait_for_evidence", "unknown")
        with pytest.raises(ServiceFault) as missing_output:
            owner.result(task_id)
        assert missing_output.value.status == 404
    replay = read_restore_prefix(journal)
    assert replay["records"][: len(records)] == records
    assert replay["checkpoint"]["coverageScopes"] == []
    assert [
        item["record"]["data"]["kind"]
        for item in replay["records"]
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("jobId") == result["jobId"]
    ] == ["worker_launch_claimed", "worker_stop_reconciled"]
    assert (
        fixture.docker(
            "exec",
            "--user",
            "10001:10001",
            e.container,
            "python",
            "-I",
            "-c",
            "from pathlib import Path; print(Path('/tmp/worker-reconcile-observed').exists())",
        ).strip()
        == "False"
    )


def published_reconciliation(e: WorkEnvironment, task: UUID) -> dict[str, Any]:
    """Read the public view directly; pending custody must remain a visible denial."""
    deadline = time.monotonic() + 20
    while True:
        try:
            return e.client.task(task)
        except ServiceFault as error:
            assert (error.code, error.status) == ("temporarily_unavailable", 503)
        assert time.monotonic() < deadline, "worker_reconciliation_not_published"
        time.sleep(0.1)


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
def test_reconciliation_publication_outage_blocks_acknowledgement_and_retries_original_hold(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task = prepared_session_driver(
        e, "reconcile_pause_before_terminal", source=RECONCILE_WORKER_SOURCE
    )
    driver = e.container
    boundary = wait_session_driver(fixture, driver, boundary=True)
    assert boundary["phase"] == "source_commit"
    original = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert original["state"] == "pending"
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    with pytest.raises(ServiceFault) as pending:
        e.client.task(task)
    assert (pending.value.code, pending.value.status) == ("temporarily_unavailable", 503)
    with closing(
        WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
    ) as owner:
        with pytest.raises(ServiceFault) as owner_pending:
            owner.task(task)
        assert (owner_pending.value.code, owner_pending.value.status) == (
            "temporarily_unavailable",
            503,
        )
    next_message, next_permission = request_with_disclosure(
        e, accept_seconds=60, complete_seconds=180
    )
    with pytest.raises(ServiceFault) as admission:
        e.client.deliver(next_message, disclosure_receipt=next_permission)
    assert (admission.value.code, admission.value.status) == ("temporarily_unavailable", 503)
    journal.stop_custodian()
    release_session_boundary(fixture, driver)
    failed = wait_session_driver(fixture, driver)
    assert (failed["status"], failed["phase"], failed["code"], failed["httpStatus"]) == (
        "denied",
        "reconcile_stopped",
        "journal_unavailable",
        503,
    )
    assert failed["oldChannelStatus"] == 403
    journal.start_custodian()
    view = published_reconciliation(e, task)
    assert view["lifecycle"] == "open" and view["progress"] == "recovering"
    assert view["executionObservation"]["state"] == "stopped" and "resultRef" not in view
    assert view["acceptedTerms"]["completeBy"] == boundary["taskCompleteBy"]
    current = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert current["state"] == "committed" and current["intentReceipt"] == original["intentReceipt"]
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
        ) == (1, 0, 0)
    assert e.client.deliver(next_message, disclosure_receipt=next_permission)["state"] == "recorded"
    replay = read_restore_prefix(journal)
    returns = [
        item
        for item in replay["records"]
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "worker_stop_reconciled"
    ]
    assert len(returns) == 1 and returns[0]["record"]["data"]["jobId"] == boundary["jobId"]
    assert (
        fixture.docker(
            "exec",
            "--user",
            "10001:10001",
            e.container,
            "python",
            "-I",
            "-c",
            "from pathlib import Path; print(Path('/tmp/worker-reconcile-observed').exists())",
        ).strip()
        == "False"
    )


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
def test_reconciliation_source_cas_rechecks_owner_cancellation_before_reservation_transfer(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task = prepared_session_driver(
        e, "reconcile_pause_after_intent", source=RECONCILE_WORKER_SOURCE
    )
    driver = e.container
    boundary = wait_session_driver(fixture, driver, boundary=True)
    assert boundary["phase"] == "intent"
    original = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert original["state"] == "pending"
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    with closing(
        WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
    ) as owner:
        before = owner.task(task)
        assert before["executionObservation"]["state"] == "unknown"
        assert before["revision"] == boundary["taskRevision"]
        command = owner.cancel(task, before["revision"], command_id=uuid4())
        assert command["cancellation"]["state"] == "requested"
    release_session_boundary(fixture, driver)
    failed = wait_session_driver(fixture, driver)
    assert (failed["status"], failed["code"], failed["httpStatus"]) == (
        "denied",
        "worker_stop_plan_stale",
        409,
    )
    assert failed["oldChannelStatus"] == 403
    view = e.client.task(task)
    assert view["lifecycle"] == "open" and view["progress"] == "recovering"
    assert view["executionObservation"]["state"] == "unknown"
    assert view["cancellation"]["state"] in {"requested", "unconfirmed"}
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
        ) == (0, 1, 1)
        assert capacity["uncertainRunning"] == 1
    journal.restart_custodian()
    current = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert current == original
    replay = read_restore_prefix(journal)
    assert replay["checkpoint"]["unresolvedCount"] >= 1
    assert not any(
        item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "worker_stop_reconciled"
        for item in replay["records"]
    )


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
@pytest.mark.parametrize("point", ["reconcile_before_terminal", "reconcile_after_terminal"])
def test_reconciliation_source_loss_keeps_one_pending_place_without_replay(
    work_environment: WorkEnvironment,
    point: WorkerSessionMode,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task = prepared_session_driver(e, point, source=RECONCILE_WORKER_SOURCE)
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == (
        "independent_commit" if point == "reconcile_after_terminal" else "source_commit"
    )
    deadline = time.monotonic() + 10
    while True:
        state = json.loads(fixture.docker("inspect", "--format", "{{json .State}}", e.container))
        if not state["Running"]:
            break
        assert time.monotonic() < deadline, "worker_reconciliation_source_exit_not_observed"
        time.sleep(0.05)
    assert state["ExitCode"] == 8
    original = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert original["state"] == ("committed" if point == "reconcile_after_terminal" else "pending")
    journal.restart_custodian()
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    view = published_reconciliation(e, task)
    assert view["taskRef"] == boundary["taskRef"]
    assert view["lifecycle"] == "open" and view["progress"] == "recovering"
    assert view["executionObservation"]["state"] == "stopped" and "resultRef" not in view
    assert view["acceptedTerms"]["completeBy"] == boundary["taskCompleteBy"]
    current = journal.sdk("transaction", role="reader", transactionId=boundary["transactionId"])
    assert current["state"] == "committed" and current["intentReceipt"] == original["intentReceipt"]
    if point == "reconcile_after_terminal":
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
        ) == (1, 0, 0)
    replay = read_restore_prefix(journal)
    commits = [
        item["record"]["data"]
        for item in replay["records"]
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("jobId") == boundary["jobId"]
    ]
    assert [cap["kind"] for cap in commits] == ["worker_launch_claimed", "worker_stop_reconciled"]
    assert commits[-1]["sessionId"] == boundary["sessionId"] and commits[-1]["generation"] == 1
    assert commits[-1]["expiresAt"] == boundary["expiresAt"]
    assert (
        fixture.docker(
            "exec",
            "--user",
            "10001:10001",
            e.container,
            "python",
            "-I",
            "-c",
            "from pathlib import Path; print(Path('/tmp/worker-reconcile-observed').exists())",
        ).strip()
        == "False"
    )
    assert replay["checkpoint"]["coverageScopes"] == []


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
def test_a_lost_job_with_a_closed_gap_still_needs_a_signed_stop(
    work_environment: WorkEnvironment,
) -> None:
    """Close a gap of the first job as the operator of a planned stop does."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, _ = prepared_session_driver(e, "reconcile_gapped", source=RECONCILE_WORKER_SOURCE)
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert (boundary["phase"], boundary["refusal"]) == ("gapped", "journal_capture_pending")
    held = "SELECT pending,running,return_reserved FROM control.work_capacity"
    gaps = "SELECT count(*) FROM control.recovery_session_gaps"
    administrator = create_pool(
        fixture.operator_settings().model_copy(update={"name": settings.database.name}),
        1,
        control=False,
    )
    try:
        with administrator.begin() as connection:
            assert connection.execute(text(gaps)).scalar_one() == 1
            connection.execute(text("SET LOCAL session_replication_role='replica'"))
            close_gaps(connection, closable_gaps(connection))
            assert connection.execute(text(gaps)).scalar_one() == 0
            # The closure releases nothing; only the stop below does.
            assert tuple(connection.execute(text(held)).one()) == (0, 1, 1)
        release_session_boundary(fixture, e.container)
        result = wait_session_driver(fixture, e.container)
        assert result["status"] == "reconciled" and result["oldChannelStatus"] == 403, result
        with administrator.begin() as connection:
            assert tuple(connection.execute(text(held)).one()) == (1, 0, 0)
    finally:
        administrator.dispose()
    (stop,) = [
        record["record"]["data"]
        for record in all_records(journal)
        if record["record"]["phase"] == "commit"
        and record["record"]["data"].get("kind") == "worker_stop_reconciled"
    ]
    assert stop["jobId"] == boundary["jobId"] and stop["beforeJobState"] == "lost"
    # The missed revocation is not invented afterwards.
    assert "interruptRecordHash" not in stop
