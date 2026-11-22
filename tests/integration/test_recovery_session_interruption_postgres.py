"""Capture the restart sweep's mandatory interruption through the installed runtime (ticket 47).

Rows I2 and I3 (published root) of the session matrix, through the real
installed supervisor and the real service poll loop. The supervisor driver
prepares a genuine captured launch and exits without stopping it (its
``launch_only`` mode). The restarted service is a new runtime holder, so its
``WorkerStore.poll`` sweeps the stale channel. With custody available the
sweep records a published ``job_interrupted`` change bound to the original
job, the exact channel generation and the launch terminal. During custody
loss the revocation still commits with a sticky gap, and capacity stays held.

These cases are not run by default: they need the Docker service rig and set
``MYCELIAL_RECOVERY_SESSION_INTEGRATION=1``.
"""

from __future__ import annotations

import json
import os
import platform
import time
from typing import Any
from uuid import UUID, uuid5

import pytest
from sqlalchemy import text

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
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RECOVERY_SESSION_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires the installed supervisor, the service poll loop and independent custody",
    ),
]

_ENVIRONMENT = {
    "acceptance": 60,
    "candidates": 3,
    "capture_provider": True,
    "capture_provider_worker": True,
}


def _abandon_launch(e: WorkEnvironment) -> tuple[Any, UUID, dict[str, Any]]:
    """Leave one captured, active launch behind a supervisor that exits without stopping it."""
    fixture = e.disclosure.case[0].fixture
    settings, task = prepared_session_driver(e, "launch_only")
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "launch_acknowledged", boundary
    release_session_boundary(fixture, e.container)
    deadline = time.monotonic() + 10
    while True:
        state = json.loads(fixture.docker("inspect", "--format", "{{json .State}}", e.container))
        if not state["Running"]:
            break
        assert time.monotonic() < deadline, "launch_driver_exit_not_observed"
        time.sleep(0.05)
    assert state["ExitCode"] == 0
    return settings, task, boundary["job"]


def _wait_lost(e: WorkEnvironment, task: UUID) -> dict[str, Any]:
    """Wait for the new runtime's restart sweep to revoke the abandoned channel."""
    deadline = time.monotonic() + 30
    while True:
        with e.operator.begin() as connection:
            row = (
                connection.execute(
                    text(
                        "SELECT job_id,job,session,session_active FROM control.worker_jobs "
                        "WHERE task_id=:task"
                    ),
                    {"task": task},
                )
                .mappings()
                .one()
            )
        if not row["session_active"]:
            return dict(row)
        assert time.monotonic() < deadline, "restart_sweep_not_observed"
        time.sleep(0.1)


def _interruptions(records: list[dict[str, Any]], phase: str) -> list[dict[str, Any]]:
    return [
        record
        for record in records
        if record["record"]["phase"] == phase
        and record["record"]["data"].get("plan", {}).get("operation") == "job_interrupted"
    ]


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_restart_sweep_publishes_one_mandatory_interruption_of_the_exact_channel(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task, job = _abandon_launch(e)
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    row = _wait_lost(e, task)
    assert row["job"]["state"] == "lost" and row["session"]["state"] == "revoked"
    assert row["job"]["jobId"] == job["jobId"] and row["job"]["createdAt"] == job["createdAt"]
    deadline = time.monotonic() + 20
    while True:
        records = all_records(journal)
        commits = _interruptions(records, "commit")
        if commits:
            break
        assert time.monotonic() < deadline, "interruption_terminal_not_published"
        time.sleep(0.2)
    launches = [
        record
        for record in records
        if record["record"]["phase"] == "commit"
        and record["record"]["data"].get("kind") == "worker_launch_claimed"
    ]
    assert len(launches) == 1 and len(commits) == 1 and len(_interruptions(records, "intent")) == 1
    record = commits[0]["record"]
    assert record["scopes"] == ["child", "session"]
    plan, after = record["data"]["plan"], record["data"]["after"]
    session = row["session"]
    assert plan["mandatory"] is True
    assert plan["changeId"] == str(uuid5(UUID(job["jobId"]), f"interrupt:1:{session['sessionId']}"))
    assert plan["root"] == {
        "origin": "worker_launch",
        "state": "published",
        "recordHash": launches[0]["recordHash"],
    }
    assert plan["parentHash"] == launches[0]["recordHash"]
    before = plan["before"]
    # launch_only never dispatched, so the bound before state is the starting row.
    assert before["jobState"] == "starting" and before["sessionState"] == "active"
    assert (before["sessionId"], before["generation"]) == (session["sessionId"], 1)
    assert (after["jobState"], after["sessionState"]) == ("lost", "revoked")
    assert after["revokedAt"] == session["revokedAt"]
    assert after["expiresAt"] == session["expiresAt"] == before["expiresAt"]
    assert after["executionObservation"] == "unknown" and after.get("stopEvidence") is None
    assert (
        after["capacity"]
        == before["capacity"]
        == {
            "pending": 0,
            "running": 1,
            "returnReserved": 1,
        }
    )
    with e.operator.begin() as connection:
        assert tuple(
            connection.execute(
                text("SELECT pending,running,return_reserved FROM control.work_capacity")
            ).one()
        ) == (0, 1, 1)
        assert (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_session_gaps")
            ).scalar_one()
            == 0
        )
        relay = connection.execute(
            text(
                "SELECT terminal_receipt IS NOT NULL FROM control.recovery_session_changes "
                "WHERE change_id=:id"
            ),
            {"id": UUID(plan["changeId"])},
        ).scalar_one()
        assert relay is True
    # No token verifier or private body reaches custody.
    encoded = json.dumps(record["data"])
    assert "session_sha256" not in encoded and "inputRefs" not in encoded
    journal.restart_custodian()
    replay = read_restore_prefix(journal)
    assert replay["records"] == all_records(journal)
    assert replay["checkpoint"]["coverageScopes"] == []


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_restart_sweep_during_custody_loss_commits_a_sticky_gap_and_keeps_holds(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task, job = _abandon_launch(e)
    # With capture enrolled a runtime may sweep only under a live captured
    # coordinator lease, which needs custody (decision 50). Custody is lost
    # after the new runtime acquired it: the daemon exits on the sweep's own
    # session-change reservation, before anything is durable.
    journal.stop_custodian()
    journal.start_custodian(registry_fault="session_reserve_exit")
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    row = _wait_lost(e, task)
    assert journal.custodian_has_exited()
    assert row["job"]["state"] == "lost" and row["job"]["jobId"] == job["jobId"]
    with e.operator.begin() as connection:
        gap = connection.execute(
            text(
                "SELECT first_change_id FROM control.recovery_session_gaps "
                "WHERE family='worker_jobs' AND subject=:job"
            ),
            {"job": row["job_id"]},
        ).scalar_one()
        assert gap == uuid5(UUID(job["jobId"]), f"interrupt:1:{row['session']['sessionId']}")
        assert (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_session_changes WHERE subject=:job"),
                {"job": row["job_id"]},
            ).scalar_one()
            == 0
        )
        # Interruption keeps running and return capacity: only stop evidence releases it.
        assert tuple(
            connection.execute(
                text("SELECT pending,running,return_reserved FROM control.work_capacity")
            ).one()
        ) == (0, 1, 1)
    journal.start_custodian()
    time.sleep(3)  # Several poll rounds with custody back.
    records = all_records(journal)
    # The gap is sticky until ticket 49: nothing is published after the fact.
    assert _interruptions(records, "commit") == [] and _interruptions(records, "intent") == []
    with e.operator.begin() as connection:
        assert (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_session_gaps WHERE subject=:job"),
                {"job": row["job_id"]},
            ).scalar_one()
            == 1
        )
        assert tuple(
            connection.execute(
                text("SELECT pending,running,return_reserved FROM control.work_capacity")
            ).one()
        ) == (0, 1, 1)
