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
# The provider registry already grants the sorted scopes accounting, child,
# fencing and session; this also gives the services the accounting profile.
_ACCOUNTING_ENVIRONMENT = _ENVIRONMENT | {"capture_provider_accounting": True}


def _abandon_launch(
    e: WorkEnvironment, *, accounting: bool = False
) -> tuple[Any, UUID, dict[str, Any]]:
    """Leave one captured, active launch behind a supervisor that exits without stopping it."""
    fixture = e.disclosure.case[0].fixture
    settings, task = prepared_session_driver(e, "launch_only", accounting=accounting)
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


CHANNEL_DENIED = ["job_authority_unavailable", 403]


def _driven(e: WorkEnvironment) -> dict[str, Any]:
    """Wait for the installed session driver's single bounded result."""
    result = wait_session_driver(e.disclosure.case[0].fixture, e.container)
    assert result["status"] == "continued", result
    return result


def _relay_published(e: WorkEnvironment, key: UUID) -> bool | None:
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


def _assert_interrupted_own_job(result: dict[str, Any]) -> dict[str, Any]:
    """I1: the caller's own job is lost and revoked; every hold and the task stay."""
    launched: dict[str, Any] = result["launched"]
    after: dict[str, Any] = result["afterInterrupt"]
    assert (launched["job_state"], launched["session_active"]) == ("starting", True)
    assert launched["relays"] == launched["gaps"] == 0
    assert (after["job_state"], after["session_state"]) == ("lost", "revoked")
    assert after["session_active"] is False and after["relays"] == 1 and after["gaps"] == 0
    # Interruption never proves stopping: capacity stays held, the task stays open.
    assert after["capacity"] == launched["capacity"] == [0, 1, 1]
    assert (after["lifecycle"], after["observation"]) == ("open", "unknown")
    # Dependents: the old channel is dead and the task cannot launch again.
    assert result["oldGuard"] == CHANNEL_DENIED
    assert result["relaunch"] is not None, result
    # R: an exact retry is a no-op (the revoked row is no longer selected).
    assert result["afterRetry"] == after
    return after


def _interruption_commit(records: list[dict[str, Any]], key: str) -> dict[str, Any]:
    """Return the single committed interruption with this key; exactly one intent exists."""
    commits = _interruptions(records, "commit")
    intents = _interruptions(records, "intent")
    assert len(commits) == len(intents) == 1
    record: dict[str, Any] = commits[0]["record"]
    assert record["data"]["plan"]["changeId"] == key
    return record


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_own_job_interruption_after_a_lost_outcome_publishes_and_denies_dependents(
    work_environment: WorkEnvironment,
) -> None:
    """I1 N/R: ``run_prepared`` loses the outcome after a real dispatch."""
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    prepared_session_driver(e, "session_interrupt_own")
    result = _driven(e)
    _assert_interrupted_own_job(result)
    assert result["afterInterrupt"]["published"] == 1 and result["lostTerminal"] is False
    assert _relay_published(e, UUID(result["interruptKey"])) is True
    records = all_records(journal)
    record = _interruption_commit(records, result["interruptKey"])
    assert record["scopes"] == ["child", "session"]
    plan = record["data"]["plan"]
    launches = [
        item
        for item in records
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "worker_launch_claimed"
    ]
    assert len(launches) == 1
    assert plan["mandatory"] is True
    assert plan["root"] == {
        "origin": "worker_launch",
        "state": "published",
        "recordHash": launches[0]["recordHash"],
    }
    # Decision 9: the bound before-state is the dispatched (running) row.
    assert plan["before"]["jobState"] == "running"
    after = record["data"]["after"]
    assert (after["jobState"], after["sessionState"]) == ("lost", "revoked")
    assert after["executionObservation"] == "unknown" and after.get("stopEvidence") is None
    replay = read_restore_prefix(journal)
    assert replay["records"] == all_records(journal)
    assert replay["checkpoint"]["coverageScopes"] == []


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_cancellation_of_a_lost_job_settles_only_after_its_interruption_is_published(
    work_environment: WorkEnvironment,
) -> None:
    """I5: settlement is refused while the I1 terminal is pending, then allowed."""
    e = work_environment
    journal = e.provider_journal
    assert journal is not None
    prepared_session_driver(e, "session_interrupt_settle")
    result = _driven(e)
    after = _assert_interrupted_own_job(result)
    # The I1 terminal publication failed once: the relay is committed, pending.
    assert result["lostTerminal"] is True and after["published"] == 0
    assert result["afterCancel"]["cancellation"] == "requested"
    pending = result["settleWhilePending"]
    assert pending["cancellation"] == "requested" and pending["published"] == 0
    assert pending["capacity"] == after["capacity"]
    settled = result["settleAfterPublication"]
    assert settled["published"] == 1 and settled["cancellation"] == "unconfirmed"
    # Settlement of a lost job releases nothing: only stop evidence does.
    assert settled["capacity"] == after["capacity"]
    assert (settled["job_state"], settled["session_state"]) == ("lost", "revoked")
    assert _relay_published(e, UUID(result["interruptKey"])) is True
    _interruption_commit(all_records(journal), result["interruptKey"])


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_lease_denials_during_custody_loss_write_nothing_and_release_nothing(
    work_environment: WorkEnvironment,
) -> None:
    """I6 N/O: expired process and SQL leases deny the live channel lazily."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    prepared_session_driver(e, "session_fence_outage")
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "launched", boundary
    before = all_records(journal)
    journal.stop_custodian()
    release_session_boundary(fixture, e.container)
    result = _driven(e)
    assert result["processLeaseDenial"] == CHANNEL_DENIED
    assert result["sqlLeaseDenial"] == CHANNEL_DENIED
    # A denial is not a stop: no SQL change, no record, no gap, no release.
    assert result["afterDenials"] == result["launched"]
    assert result["launched"]["session_active"] is True
    assert result["launched"]["relays"] == result["launched"]["gaps"] == 0
    journal.start_custodian()
    assert all_records(journal) == before


def _accounting_gaps(e: WorkEnvironment) -> int:
    with e.operator.begin() as connection:
        return int(
            connection.execute(
                text("SELECT count(*) FROM control.recovery_accounting_gaps")
            ).scalar_one()
        )


def _interruption_relay(e: WorkEnvironment, job: UUID) -> tuple[UUID, bool]:
    """Return the job's interruption relay key and whether its terminal exists."""
    with e.operator.begin() as connection:
        row = connection.execute(
            text(
                "SELECT change_id,terminal_receipt IS NOT NULL "
                "FROM control.recovery_session_changes WHERE subject=:job "
                "AND capsule->'plan'->>'operation'='job_interrupted'"
            ),
            {"job": job},
        ).one()
    return row[0], bool(row[1])


@pytest.mark.parametrize("work_environment", [_ACCOUNTING_ENVIRONMENT], indirect=True)
def test_restart_sweep_with_accounting_capture_publishes_without_a_quota_gap(
    work_environment: WorkEnvironment,
) -> None:
    """I2 N with accounting enrolled: the relay charge has its owner (decision 54)."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task, job = _abandon_launch(e, accounting=True)
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        accounting_journal=journal,
    )
    row = _wait_lost(e, task)
    assert row["job"]["jobId"] == job["jobId"] and row["job"]["state"] == "lost"
    key, published = _interruption_relay(e, row["job_id"])
    deadline = time.monotonic() + 20
    while not published:
        assert time.monotonic() < deadline, "interruption_terminal_not_published"
        time.sleep(0.2)
        key, published = _interruption_relay(e, row["job_id"])
    assert key == uuid5(UUID(job["jobId"]), f"interrupt:1:{row['session']['sessionId']}")
    assert _accounting_gaps(e) == 0
    with e.operator.begin() as connection:
        assert (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_session_gaps")
            ).scalar_one()
            == 0
        )
        assert tuple(
            connection.execute(
                text("SELECT pending,running,return_reserved FROM control.work_capacity")
            ).one()
        ) == (0, 1, 1)
    records = all_records(journal)
    assert len(_interruptions(records, "commit")) == 1
    # The relay's storage charge is an accounting change owned by the
    # interruption's own session intent.
    [intent] = _interruptions(records, "intent")
    owners = [
        item
        for item in records
        if item["record"]["phase"] == "intent"
        and item["record"]["data"].get("plan", {}).get("ownerOperationId")
        == intent["record"]["transactionId"]
    ]
    assert len(owners) == 1, owners


@pytest.mark.parametrize("work_environment", [_ACCOUNTING_ENVIRONMENT], indirect=True)
def test_custody_lost_at_an_interruption_quota_charge_commits_the_page_with_a_quota_gap(
    work_environment: WorkEnvironment,
) -> None:
    """I2 O with accounting: custody dies at the page's quota reservation.

    The page still commits (the session intent is durable), the quota gap is
    sticky, the sweep does not stop, and the interruption terminal is
    published after custody returns. Crossing a second page needs more than
    ``INTERRUPT_BATCH`` (16) abandoned channels, which this rig cannot launch
    cheaply. That part is covered by the unit tests only.
    """
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task, job = _abandon_launch(e, accounting=True)
    journal.stop_custodian()
    journal.start_custodian(registry_fault="interrupt_quota_exit")
    e.container = start_service(
        fixture,
        settings,
        os.environ["MYCELIAL_SERVICE_IMAGE"],
        recovery_journal=journal,
        accounting_journal=journal,
    )
    row = _wait_lost(e, task)
    deadline = time.monotonic() + 30
    while not journal.custodian_has_exited():
        assert time.monotonic() < deadline, "custody_loss_not_observed"
        time.sleep(0.1)
    assert row["job"]["jobId"] == job["jobId"] and row["job"]["state"] == "lost"
    key, published = _interruption_relay(e, row["job_id"])
    assert key == uuid5(UUID(job["jobId"]), f"interrupt:1:{row['session']['sessionId']}")
    # The session relay committed with its intent; only the quota proof gapped.
    assert published is False
    assert _accounting_gaps(e) == 1
    with e.operator.begin() as connection:
        assert (
            connection.execute(
                text("SELECT count(*) FROM control.recovery_session_gaps")
            ).scalar_one()
            == 0
        )
        assert tuple(
            connection.execute(
                text("SELECT pending,running,return_reserved FROM control.work_capacity")
            ).one()
        ) == (0, 1, 1)
    journal.start_custodian()
    deadline = time.monotonic() + 30
    while not published:
        assert time.monotonic() < deadline, "interruption_terminal_not_resumed"
        time.sleep(0.2)
        _, published = _interruption_relay(e, row["job_id"])
    # The service kept polling after the gapped page; the quota gap is sticky.
    assert json.loads(fixture.docker("inspect", "--format", "{{json .State}}", e.container))[
        "Running"
    ]
    assert _accounting_gaps(e) == 1
    records = all_records(journal)
    assert len(_interruptions(records, "commit")) == 1
    assert len(_interruptions(records, "intent")) == 1
