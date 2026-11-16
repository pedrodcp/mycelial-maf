"""Capture validated checkpoint control without retaining state bytes in custody."""

from __future__ import annotations

import os
import platform
from contextlib import closing
from uuid import UUID

import pytest

from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_recovery_worker_reconcile_postgres import RECONCILE_WORKER_SOURCE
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
from tests.integration.test_work_postgres import WorkEnvironment
from tools.recovery_journal_records_fixture import read_record_page, read_restore_prefix
from tools.recovery_worker_session_fixture import (
    WorkerSessionMode,
    release_session_boundary,
    wait_session_driver,
)
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A01", "A52", "A55", "A67", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_WORKER_CHECKPOINT_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires genuine installed checkpoint observation and independent custody",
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
            "capture_provider_checkpoint": True,
        }
    ],
    indirect=True,
)
@pytest.mark.parametrize("mode", ["checkpoint_created", "checkpoint_concurrent"])
def test_checkpoint_acknowledgement_retains_control_after_real_stop_without_replay(
    work_environment: WorkEnvironment,
    mode: WorkerSessionMode,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task_id = prepared_session_driver(e, mode, source=RECONCILE_WORKER_SOURCE)
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "checkpoint_acknowledged"
    assert boundary["observedExecution"] == "completed"
    assert boundary["acknowledgements"] == (2 if mode == "checkpoint_concurrent" else 1)
    checkpoint = boundary["checkpoint"]
    page = read_record_page(journal, after_sequence=0, limit=64)
    assert "records" in page, page
    records = page["records"]
    checkpoints = [
        item
        for item in records
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "worker_checkpoint_created"
    ]
    assert len(checkpoints) == 1, (
        "checkpoint acknowledgement retained no independent checkpoint control evidence"
    )
    cap = checkpoints[0]["record"]["data"]
    assert cap["jobId"] == boundary["jobId"] and cap["generation"] == 1
    assert cap["taskRef"] == {"agentId": settings.instance_id, "taskId": str(task_id)}
    assert cap["checkpointId"] == checkpoint["checkpointId"]
    assert cap["stateSha256"] == checkpoint["stateSha256"]
    assert cap["createdAt"] == checkpoint["createdAt"]
    assert cap["handlerRef"] == checkpoint["handlerRef"]
    assert cap["validatorRef"] == checkpoint["validatorRef"]
    assert "state" not in cap and "saved" not in cap
    # Custody must already have the terminal while the installed supervisor is
    # still blocked before return_pending or any later publication opportunity.
    release_session_boundary(fixture, e.container)
    result = wait_session_driver(fixture, e.container)
    assert result["status"] == "checkpointed", result
    assert result["checkpoint"] == checkpoint
    journal.restart_custodian()
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    view = e.client.task(task_id)
    assert view["lifecycle"] == "open" and view["progress"] == "recovering"
    assert view["executionObservation"]["state"] == "stopped" and "resultRef" not in view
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
        with pytest.raises(ServiceFault) as missing_result:
            owner.result(task_id)
        assert missing_result.value.status == 404
    replay = read_restore_prefix(journal)
    assert replay["records"][: len(records)] == records
    assert replay["checkpoint"]["coverageScopes"] == []
    assert [
        item["record"]["data"]["kind"]
        for item in replay["records"]
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("jobId") == result["jobId"]
    ] == ["worker_launch_claimed", "worker_checkpoint_created", "worker_returned"]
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
