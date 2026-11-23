"""Continue a captured checkpoint and capture the continued job's chain (ticket 47 WP2).

Rows K1, K2, W1-W4 and K4 for W2 checkpoints (decision 40) of the session
matrix, through the public installed seams
(``ExecutionRecovery.checkpoint/continue_checkpoint``, ``WorkerStore.prepare,
replace_session, return_pending, run_prepared``), against real PostgreSQL at
schema 80 and the provider's independent custody. The first job keeps ticket
31's capture. The continuation upsert replaces the task's job only after the
identical stopped/revoked archive, which the v0080 guard checks.

Captured continuations need the producer custody profile and socket, which
only the service container's registered source UID holds. The real installed
supervisor driver (``tools/recovery_session_continuation_fixture.py``)
therefore runs every source step in that container (decision 51). This host
checks only committed rows and the public journal pages.

These cases are not run by default: they need the Docker service rig and set
``MYCELIAL_RECOVERY_SESSION_INTEGRATION=1``.
"""

from __future__ import annotations

import os
import platform
import time
from typing import Any
from uuid import UUID, uuid5

import pytest
from sqlalchemy import text

from mycelial.services.operator import configure_retention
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
from tests.integration.test_work_postgres import WorkEnvironment
from tools.recovery_journal_records_fixture import read_restore_prefix
from tools.recovery_worker_session_fixture import release_session_boundary, wait_session_driver

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_SESSION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires real PostgreSQL, the installed supervisor and independent custody",
    ),
]

_ENVIRONMENT = {
    "acceptance": 60,
    "candidates": 3,
    "capture_provider": True,
    "capture_provider_worker": True,
    "capture_provider_checkpoint": True,
    "custody_bytes": 67108864,
}
STOP_UNKNOWN = ["supervisor_stop_unknown", 409]
CHANNEL_DENIED = ["job_authority_unavailable", 403]


def session_items(records: list[dict[str, Any]], operation: str, phase: str = "commit") -> list:
    """Select one phase of one session-change operation from a full record prefix."""
    return [
        item
        for item in records
        if item["record"]["phase"] == phase
        and item["record"]["data"].get("plan", {}).get("operation") == operation
        and (phase != "commit" or item["record"]["data"].get("kind") == "session_changed")
    ]


def kind_items(records: list[dict[str, Any]], kind: str) -> list[dict[str, Any]]:
    """Select committed records of one ticket 31 kind from a full record prefix."""
    return [
        item
        for item in records
        if item["record"]["phase"] == "commit" and item["record"]["data"].get("kind") == kind
    ]


def driver_result(e: WorkEnvironment) -> dict[str, Any]:
    """Wait for the driver's single bounded result and require a clean exit."""
    fixture = e.disclosure.case[0].fixture
    result = wait_session_driver(fixture, e.container)
    assert result["status"] == "continued", result
    return result


def relay_published(e: WorkEnvironment, key: UUID) -> bool | None:
    """Report whether one session relay has its terminal (``None``: no relay)."""
    with e.operator.begin() as connection:
        value = connection.execute(
            text(
                "SELECT terminal_receipt IS NOT NULL FROM control.recovery_session_changes "
                "WHERE change_id=:key"
            ),
            {"key": key},
        ).scalar_one_or_none()
    return None if value is None else bool(value)


def assert_restore_replays(e: WorkEnvironment) -> list[dict[str, Any]]:
    """L: restore replays exactly the published prefix and still covers nothing."""
    journal = e.provider_journal
    assert journal is not None
    records = all_records(journal)
    replay = read_restore_prefix(journal)
    assert replay["records"] == records
    assert replay["checkpoint"]["coverageScopes"] == []
    return records


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_captured_continuation_publishes_k1_and_its_chain_before_use(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    _, task = prepared_session_driver(e, "continuation_chain")
    result = driver_result(e)
    first = UUID(result["firstCheckpointId"])
    assert result["earlyContinue"] == STOP_UNKNOWN
    # K1: new derived identities, the original attempt, the next generation.
    assert result["continuedJobId"] == result["derived"]["jobId"] != result["firstJobId"]
    assert result["derived"]["key"] == str(uuid5(first, "continuation"))
    assert result["continuedAttemptId"] == result["attemptId"]
    assert result["continuedGeneration"] == 2
    assert result["continuedCompleteBy"] <= result["firstCompleteBy"]
    assert result["continuedValueMatches"] is True
    # A consumed checkpoint is never continued twice; old channels stay dead.
    assert result["consumedContinue"] == STOP_UNKNOWN
    assert result["oldGuard"] == CHANNEL_DENIED
    assert result["replacedGeneration"] == 3
    assert result["continuedGuard"] == CHANNEL_DENIED
    assert result["savedRetryEqual"] is True
    assert result["currentGeneration"] == 3
    assert result["lifecycle"] == "completed"
    assert result["recoveryMode"] == "continue_checkpoint"
    with e.operator.begin() as connection:
        archived = (
            connection.execute(
                text("SELECT job,session FROM control.worker_history WHERE job_id=:id"),
                {"id": UUID(result["firstJobId"])},
            )
            .mappings()
            .one()
        )
        assert archived["job"]["state"] == "stopped"
        assert archived["session"]["state"] == "revoked"
        current = connection.execute(
            text("SELECT job_id FROM control.worker_jobs WHERE task_id=:task"), {"task": task}
        ).scalar_one()
        assert str(current) == result["continuedJobId"]
        consumed = connection.execute(
            text("SELECT consumed FROM control.worker_checkpoints WHERE checkpoint_id=:id"),
            {"id": first},
        ).scalar_one()
        assert consumed is True
    # Published before the channel was returned (the driver used it afterwards).
    assert relay_published(e, uuid5(first, "continuation")) is True
    records = assert_restore_replays(e)
    roots = session_items(records, "job_continued")
    assert len(roots) == 1 and len(session_items(records, "job_continued", "intent")) == 1
    facts = roots[0]["record"]["data"]["plan"]["continuation"]
    assert facts["previousJobId"] == result["firstJobId"]
    assert facts["checkpointId"] == str(first)
    assert facts["attemptId"] == result["attemptId"]
    assert facts["completeBy"] == result["continuedCompleteBy"]
    # W1, W2 (one change despite the exact retry) and W3, each published once.
    assert len(session_items(records, "session_replaced")) == 1
    saved = session_items(records, "checkpoint_saved")
    assert len(saved) == 1 and len(session_items(records, "checkpoint_saved", "intent")) == 1
    assert saved[0]["record"]["data"]["plan"]["subjectId"] == result["savedCheckpointId"]
    finished = session_items(records, "job_finished")
    assert len(finished) == 1
    before = finished[0]["record"]["data"]["plan"]["before"]
    # Decision 9: the before-state is the untracked W6 running row.
    assert before["jobState"] == "running" and before["generation"] == 3
    assert finished[0]["record"]["data"]["after"]["stopEvidence"]["generation"] == 3
    # The first job keeps exactly one ticket 31 launch and return.
    assert len(kind_items(records, "worker_launch_claimed")) == 1
    assert len(kind_items(records, "worker_returned")) == 1


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_a_continued_job_returns_and_continues_again_from_its_own_checkpoint(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    prepared_session_driver(e, "continuation_again")
    result = driver_result(e)
    assert result["earlyContinue"] == STOP_UNKNOWN
    # K2: a continued job's checkpoint needs that job's own published stop.
    assert result["earlySecondContinue"] == STOP_UNKNOWN
    assert result["secondGeneration"] == 2 and result["thirdGeneration"] == 3
    assert result["attemptId"] == result["secondAttemptId"] == result["thirdAttemptId"]
    assert result["lifecycle"] == "completed"
    records = assert_restore_replays(e)
    # W4: the continued job returns to its reserved pending place.
    returned = session_items(records, "job_returned")
    assert len(returned) == 1
    data = returned[0]["record"]["data"]
    assert data["after"]["capacity"]["pending"] == data["plan"]["before"]["capacity"]["pending"] + 1
    roots = session_items(records, "job_continued")
    assert [root["record"]["data"]["plan"]["continuation"]["previousJobId"] for root in roots] == [
        result["firstJobId"],
        result["secondJobId"],
    ]
    assert [root["record"]["data"]["plan"]["continuation"]["checkpointId"] for root in roots] == [
        result["firstCheckpointId"],
        result["secondCheckpointId"],
    ]
    assert len(session_items(records, "job_finished")) == 1


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_a_continued_jobs_checkpoint_removal_binds_its_w2_creation(
    work_environment: WorkEnvironment,
) -> None:
    """K4 for W2 (decision 40): a consumed and an unconsumed W2 checkpoint's removal."""
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, _ = prepared_session_driver(e, "continuation_removal")
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "checkpoints_saved", boundary
    first, consumed, kept = (UUID(boundary[name]) for name in ("first", "consumed", "kept"))
    with e.operator.begin() as connection:
        stored: dict[str, int] = dict(
            connection.execute(
                text(
                    "SELECT checkpoint_id::text,octet_length(content) "
                    "FROM payload.worker_checkpoints"
                )
            ).all()
        )
    assert set(stored) == {str(first), str(consumed), str(kept)}
    # A genuine retention restriction shortens every bound. The source's own
    # cleanup removes the state and never waits for custody.
    with e.operator.begin() as connection:
        configure_retention(
            connection, settings.model_copy(update={"knowledge_retention_seconds": 1})
        )
    time.sleep(2)
    release_session_boundary(fixture, e.container)
    result = driver_result(e)
    assert result["pendingBeforePublication"] is True
    assert result["pendingAfterPublication"] is False
    # K3: a removed W2 checkpoint can never be continued.
    assert result["removedContinue"] == ["checkpoint_unavailable", 409]
    records = assert_restore_replays(e)
    saved = {
        item["record"]["data"]["plan"]["subjectId"]: item
        for item in session_items(records, "checkpoint_saved")
    }
    assert set(saved) == {str(consumed), str(kept)}
    k1 = {
        item["record"]["data"]["plan"]["continuation"]["checkpointId"]: item
        for item in session_items(records, "job_continued")
    }
    removals = {
        item["record"]["data"]["checkpointId"]: item["record"]["data"]
        for item in kind_items(records, "worker_checkpoint_state_removed")
    }
    # The first job's ticket 31 checkpoint and both W2 checkpoints, once each
    # despite the driver's exact retry.
    assert len(kind_items(records, "worker_checkpoint_state_removed")) == 3
    assert set(removals) == {str(first), str(consumed), str(kept)}
    for checkpoint in (consumed, kept):
        data, creation = removals[str(checkpoint)], saved[str(checkpoint)]
        state = creation["record"]["data"]["after"]
        assert data["creationRecordHash"] == creation["recordHash"]
        assert data["providerAgentId"] == state["providerAgentId"] == settings.instance_id
        assert data["payloadBytesReclaimed"] == state["stateBytes"] == stored[str(checkpoint)]
        assert state["chargedBytes"] == 8192 + state["stateBytes"]
        assert data["originalDeleteBy"] == state["deleteBy"]
        assert "state" not in data and "content" not in data
    assert removals[str(consumed)]["consumptionRecordHash"] == k1[str(consumed)]["recordHash"]
    assert "consumptionRecordHash" not in removals[str(kept)]
    assert removals[str(first)]["consumptionRecordHash"] == k1[str(first)]["recordHash"]
    with e.operator.begin() as connection:
        markers = connection.execute(
            text("SELECT count(*) FROM control.recovery_worker_checkpoint_removals")
        ).scalar_one()
        remaining = connection.execute(
            text("SELECT count(*) FROM payload.worker_checkpoints")
        ).scalar_one()
    assert markers == 3 and remaining == 0
