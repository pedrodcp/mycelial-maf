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

import json
import os
import platform
import time
from typing import Any
from uuid import UUID, uuid4, uuid5

import pytest
from sqlalchemy import Connection, text

from mycelial.services.database import create_pool
from mycelial.services.operator import configure_retention
from mycelial.services.recovery_gap_closure import closable_gaps, close_gaps
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_recovery_relay_reclaim_postgres import RECLAIM, SAVE, _refused
from tests.integration.test_recovery_worker_checkpoint_postgres import lose_source_evidence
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


def session_items(
    records: list[dict[str, Any]], operation: str, phase: str = "commit"
) -> list[dict[str, Any]]:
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


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_a_continued_jobs_checkpoint_quarantine_binds_its_w2_creation(
    work_environment: WorkEnvironment,
) -> None:
    """Ticket 61: one ticket 31 and two W2 checkpoints lose their source evidence."""
    e = work_environment
    prepared_session_driver(e, "continuation_quarantine")
    boundary = wait_session_driver(e.disclosure.case[0].fixture, e.container, boundary=True)
    assert boundary["phase"] == "checkpoints_saved", boundary
    lose_source_evidence(e)
    release_session_boundary(e.disclosure.case[0].fixture, e.container)
    result = driver_result(e)
    assert result["pendingBeforePublication"] is True
    assert result["pendingAfterPublication"] is False
    assert result["removedContinue"][0] in {"content_quarantined", "source_evidence_missing"}
    records = assert_restore_replays(e)
    creations = {
        item["record"]["data"]["plan"]["subjectId"]: item["recordHash"]
        for item in session_items(records, "checkpoint_saved")
    } | {
        item["record"]["data"]["checkpointId"]: item["recordHash"]
        for item in kind_items(records, "worker_checkpoint_created")
    }
    quarantines = kind_items(records, "worker_checkpoint_quarantined")
    # Once each, despite the driver's exact retry.
    assert len(quarantines) == 3
    assert {
        item["record"]["data"]["checkpointId"]: item["record"]["data"]["creationRecordHash"]
        for item in quarantines
    } == {str(boundary[name]): creations[boundary[name]] for name in ("first", "consumed", "kept")}


def wait_exit(e: WorkEnvironment) -> int:
    """Wait for the driver container to exit and return its exit code."""
    fixture = e.disclosure.case[0].fixture
    deadline = time.monotonic() + 20
    while True:
        state = json.loads(fixture.docker("inspect", "--format", "{{json .State}}", e.container))
        if not state["Running"]:
            return int(state["ExitCode"])
        assert time.monotonic() < deadline, "driver_exit_not_observed"
        time.sleep(0.1)


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_custody_outage_during_k1_changes_nothing_and_an_exact_retry_continues(
    work_environment: WorkEnvironment,
) -> None:
    """K1 O and R: custody dies at the K1 reservation; the same key continues later."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    prepared_session_driver(e, "continuation_custody_outage")
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "first_returned", boundary
    first = UUID(boundary["firstCheckpointId"])
    # The custodian exits on K1's own session-change reservation, after the
    # first job's ticket 31 capture is complete.
    journal.stop_custodian()
    journal.start_custodian(registry_fault="session_reserve_exit")
    release_session_boundary(fixture, e.container)
    deadline = time.monotonic() + 30
    while not journal.custodian_has_exited():
        assert time.monotonic() < deadline, "custody_loss_not_observed"
        time.sleep(0.1)
    # O: no relay and no consumption while custody is down.
    assert relay_published(e, uuid5(first, "continuation")) is None
    with e.operator.begin() as connection:
        consumed = connection.execute(
            text("SELECT consumed FROM control.worker_checkpoints WHERE checkpoint_id=:id"),
            {"id": first},
        ).scalar_one()
        assert consumed is False
    journal.start_custodian()
    result = driver_result(e)
    assert result["refusals"], result
    print("K1_OUTAGE_REFUSALS", result["refusals"])
    assert set(result["refusals"]) <= {"journal_unavailable", "ConnectionRefusedError"}
    assert result["changedWhileRefused"] == []
    refused = result["refusedFacts"]
    assert refused["job_id"] == result["firstJobId"] and refused["job_state"] == "stopped"
    assert refused["consumed"] is False and refused["archived"] == 0
    assert refused["relays"] == 0 and refused["gaps"] == 0
    # R: the retry after custody returned used the same derived identities.
    assert result["continuedJobId"] == result["sessionJobId"] == result["derived"]["jobId"]
    assert result["continuedGeneration"] == 2
    assert relay_published(e, uuid5(first, "continuation")) is True
    records = assert_restore_replays(e)
    intents = session_items(records, "job_continued", "intent")
    commits = session_items(records, "job_continued")
    assert len(intents) == len(commits) == 1
    assert commits[0]["record"]["data"]["plan"]["changeId"] == result["derived"]["key"]


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_interrupted_k1_publication_with_source_exit_never_relaunches(
    work_environment: WorkEnvironment,
) -> None:
    """K1 S and L: the source dies after the K1 commit and before its terminal."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, task = prepared_session_driver(e, "continuation_before_terminal")
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "k1_committed", boundary
    assert wait_exit(e) == 8
    first, facts = UUID(boundary["firstCheckpointId"]), boundary["facts"]
    key = uuid5(first, "continuation")
    # The owning commit happened; its terminal did not, and no channel left.
    assert facts["consumed"] is True and facts["archived"] == 1 and facts["relays"] == 1
    assert facts["job_state"] == "starting" and facts["session_active"] is True
    assert facts["job_id"] != boundary["firstJobId"]
    assert relay_published(e, key) is False
    records = all_records(journal)
    assert len(session_items(records, "job_continued", "intent")) == 1
    assert session_items(records, "job_continued") == []
    # A restarted source publishes the retained relay only, and sweeps the
    # abandoned channel; it never relaunches or re-issues anything.
    e.container = start_service(
        fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"], recovery_journal=journal
    )
    deadline = time.monotonic() + 30
    while relay_published(e, key) is not True:
        assert time.monotonic() < deadline, "k1_terminal_not_resumed"
        time.sleep(0.2)
    deadline = time.monotonic() + 30
    while True:
        with e.operator.begin() as connection:
            row = (
                connection.execute(
                    text(
                        "SELECT job_id::text AS job_id,job->>'state' AS state,session_active,"
                        "(SELECT count(*) FROM control.worker_history WHERE task_id=:task) "
                        "AS archived,(SELECT json_build_array(pending,running,return_reserved) "
                        "FROM control.work_capacity) AS capacity "
                        "FROM control.worker_jobs WHERE task_id=:task"
                    ),
                    {"task": task},
                )
                .mappings()
                .one()
            )
        if not row["session_active"]:
            break
        assert time.monotonic() < deadline, "restart_sweep_not_observed"
        time.sleep(0.2)
    assert row["job_id"] == facts["job_id"] and row["state"] == "lost"
    assert row["archived"] == 1 and row["capacity"] == facts["capacity"]
    records = assert_restore_replays(e)
    intents = session_items(records, "job_continued", "intent")
    commits = session_items(records, "job_continued")
    assert len(intents) == len(commits) == 1
    assert commits[0]["record"]["data"]["plan"] == intents[0]["record"]["data"]["plan"]
    assert len(kind_items(records, "worker_launch_claimed")) == 1
    interruptions = [
        item
        for item in records
        if item["record"]["data"].get("plan", {}).get("operation") == "job_interrupted"
        and item["record"]["data"]["plan"]["subjectId"] == facts["job_id"]
    ]
    with e.operator.begin() as connection:
        gapped = connection.execute(
            text("SELECT count(*) FROM control.recovery_session_gaps WHERE subject=:job"),
            {"job": UUID(facts["job_id"])},
        ).scalar_one()
    # Exactly one mandatory interruption of the continued channel, as a relay
    # or a gap, and it never names a root other than this K1.
    assert (len(interruptions) > 0) != (gapped == 1), (len(interruptions), gapped)
    print(
        "K1_RESTART_INTERRUPTION",
        gapped,
        [
            (item["record"]["phase"], item["record"]["data"]["plan"]["root"])
            for item in interruptions
        ],
    )
    for item in interruptions:
        root = item["record"]["data"]["plan"]["root"]
        assert root["origin"] == "job_continued", root
        assert root["state"] in {"published", "pending"}, root
        if root["state"] == "published":
            assert root["recordHash"] == commits[0]["recordHash"], root


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_two_racing_continuations_of_one_checkpoint_have_one_winner(
    work_environment: WorkEnvironment,
) -> None:
    """K1 C: the loser of two continuations of one checkpoint changes nothing."""
    e = work_environment
    prepared_session_driver(e, "continuation_concurrent")
    result = driver_result(e)
    assert result["winners"] == 1 and result["overlapped"] is True, result
    # The loser either waited and revalidated against the new job, or met
    # the source's bounded one-second pool/lock wait. Both refuse unchanged.
    assert len(result["losers"]) == 1, result
    print("K1_RACE_LOSER", result["losers"][0])
    assert result["losers"][0] in (STOP_UNKNOWN, ["rate_limited", 429]), result
    assert result["continuedJobId"] == result["derived"]["jobId"]
    after = result["afterRace"]
    assert after["job_id"] == result["continuedJobId"] and after["consumed"] is True
    assert after["archived"] == 1 and after["relays"] == 1 and after["gaps"] == 0
    assert result["retryContinue"] == STOP_UNKNOWN
    records = assert_restore_replays(e)
    assert len(session_items(records, "job_continued", "intent")) == 1
    assert len(session_items(records, "job_continued")) == 1


def lose_custody_at_next_reservation(e: WorkEnvironment) -> None:
    """Arm the custodian to exit on the next session-change reservation, then release."""
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    journal.stop_custodian()
    journal.start_custodian(registry_fault="session_reserve_exit")
    release_session_boundary(fixture, e.container)
    deadline = time.monotonic() + 60
    while not journal.custodian_has_exited():
        assert time.monotonic() < deadline, "custody_loss_not_observed"
        time.sleep(0.1)


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_a_continued_jobs_reconciled_stop_binds_its_interruption_and_waits_for_custody(
    work_environment: WorkEnvironment,
) -> None:
    """W5 and I4 N/O/R: the stop is published before capacity moves."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    prepared_session_driver(e, "continuation_reconcile")
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "continued_interrupted", boundary
    lose_custody_at_next_reservation(e)
    journal.start_custodian()
    result = driver_result(e)
    interrupted = result["afterInterrupt"]
    # K1 and I1 of the continued job, both published.
    assert (interrupted["job_state"], interrupted["session_state"]) == ("lost", "revoked")
    assert interrupted["relays"] == interrupted["published"] == 2 and interrupted["gaps"] == 0
    # O: while custody is down W5 is refused and nothing moves.
    outage = result["outage"]
    assert outage["refusals"], outage
    assert set(outage["refusals"]) <= {"journal_unavailable", "ConnectionRefusedError"}
    assert outage["changedWhileRefused"] == [] and outage["refusedFacts"] == interrupted
    reconciled = result["afterReconcile"]
    assert reconciled["job_state"] == "stopped"
    assert reconciled["relays"] == reconciled["published"] == 3 and reconciled["gaps"] == 0
    # R: an exact retry changes nothing; the channel stays dead.
    assert result["afterRetry"] == reconciled
    assert result["continuedGuard"] == CHANNEL_DENIED
    records = assert_restore_replays(e)
    [interruption] = [
        item
        for item in session_items(records, "job_interrupted")
        if item["record"]["data"]["plan"]["subjectId"] == result["secondJobId"]
    ]
    assert interruption["record"]["data"]["plan"]["changeId"] == result["interruptKey"]
    stops = session_items(records, "job_stop_reconciled")
    assert len(stops) == 1 and len(session_items(records, "job_stop_reconciled", "intent")) == 1
    data = stops[0]["record"]["data"]
    # Decision 26: a continued job's W5 names the published interruption as parent.
    assert data["plan"]["parentHash"] == interruption["recordHash"]
    assert data["plan"]["root"]["origin"] == "job_continued"
    assert data["plan"]["root"]["state"] == "published"
    assert data["plan"]["before"]["capacity"] == dict(
        zip(("pending", "running", "returnReserved"), interrupted["capacity"], strict=True)
    )
    assert data["after"]["capacity"] == dict(
        zip(("pending", "running", "returnReserved"), reconciled["capacity"], strict=True)
    )
    assert data["after"]["stopEvidence"]["state"] == "stopped"


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_reclaim_keeps_the_root_and_the_head_of_a_continued_job(
    work_environment: WorkEnvironment,
) -> None:
    """Every transition and an exact retry work without the relays between (ticket 62)."""
    e = work_environment
    prepared_session_driver(e, "continuation_reclaim")
    result = driver_result(e)
    # The first job keeps only its latest generation, and still changes its
    # channel, saves a checkpoint, returns and continues without the others.
    assert result["firstReplaced"] == [1, 2, 3]
    assert result["firstRetained"] == [3] and result["firstLater"] == [3, 4]
    root = "job_continued"
    assert result["replaced"] == [
        [root, "session_replaced", "session_replaced"],
        [root, "session_replaced"],
    ]
    assert result["interrupted"] == [
        [root, "session_replaced", "job_interrupted"],
        [root, "job_interrupted"],
    ]
    assert result["reconciled"] == [
        [root, "job_interrupted", "job_stop_reconciled"],
        [root, "job_stop_reconciled"],
    ]
    settled = result["settled"]
    assert (settled["job_state"], settled["gaps"], result["retryUnchanged"]) == ("stopped", 0, True)
    assert result["continuedGuard"] == CHANNEL_DENIED
    # Custody still holds each record that the source deleted.
    records = assert_restore_replays(e)
    kept = {
        operation: sum(
            item["record"]["data"]["plan"]["subjectId"] == result["jobId"]
            for item in session_items(records, operation)
        )
        for operation in (root, "session_replaced", "job_interrupted", "job_stop_reconciled")
    }
    assert kept == {
        root: 1,
        "session_replaced": 2,
        "job_interrupted": 1,
        "job_stop_reconciled": 1,
    }
    _check_database_rules(e, UUID(result["jobId"]))
    _check_generation_rules(e, UUID(result["firstJobId"]))


def _check_generation_rules(e: WorkEnvironment, job: UUID) -> None:
    """The delete step keeps the head, a checkpoint's generation and a whole chain."""
    spoils = {
        "none": "SELECT 1",
        "head-unpublished": """
            UPDATE control.recovery_worker_sessions SET terminal_receipt=NULL
            WHERE job_id=:job AND before_generation=4
        """,
        "older-kept": """
            INSERT INTO control.recovery_worker_sessions
                (job_id,task_id,before_generation,next_session_id,transaction_id,
                 capsule,intent_receipt,terminal_receipt)
            SELECT job_id,task_id,2,gen_random_uuid(),gen_random_uuid(),
                capsule,intent_receipt,terminal_receipt
            FROM control.recovery_worker_sessions WHERE job_id=:job AND before_generation=3
        """,
        "checkpoint": """
            UPDATE control.recovery_worker_checkpoints
            SET capsule=jsonb_set(capsule,'{generation}','4') WHERE job_id=:job
        """,
    }
    tables = ("recovery_worker_sessions", "recovery_worker_checkpoints")
    with e.operator.begin() as connection:
        rows = connection.execute(
            text("""
                SELECT transaction_id,terminal_receipt->>'recordHash' AS record_hash
                FROM control.recovery_worker_sessions WHERE job_id=:job ORDER BY before_generation
            """),
            {"job": job},
        ).all()
        assert len(rows) == 2
        for name, spoil in spoils.items():
            for index, row in enumerate(rows):
                outer = connection.begin_nested()
                for table in tables:
                    connection.exec_driver_sql(f"ALTER TABLE control.{table} DISABLE TRIGGER USER")
                connection.execute(text(spoil), {"job": job} if ":job" in spoil else {})
                for table in tables:
                    connection.exec_driver_sql(f"ALTER TABLE control.{table} ENABLE TRIGGER USER")
                batch = {
                    "kind": "worker_session",
                    "keys": [row.transaction_id],
                    "hashes": [row.record_hash],
                    "operation": uuid4(),
                }
                connection.execute(SAVE, batch)
                if name == "none" and index == 0:
                    assert [item[1] for item in connection.execute(RECLAIM, batch)] == [24576]
                else:
                    _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
                outer.rollback()


def _check_database_rules(e: WorkEnvironment, job: UUID) -> None:
    """The delete step checks each rule itself; without a spoiled row it accepts."""
    spoils = {
        "none": "SELECT 1",
        "gap": """
            INSERT INTO control.recovery_session_gaps(family,subject,first_change_id)
            VALUES('worker_jobs',:subject,gen_random_uuid())
        """,
        "root-unpublished": """
            UPDATE control.recovery_session_changes SET terminal_receipt=NULL WHERE subject=:subject
                AND ordinal=(SELECT min(ordinal) FROM control.recovery_session_changes
                    WHERE subject=:subject)
        """,
        "head-unpublished": """
            UPDATE control.recovery_session_changes SET terminal_receipt=NULL WHERE subject=:subject
                AND ordinal=(SELECT max(ordinal) FROM control.recovery_session_changes
                    WHERE subject=:subject)
        """,
    }
    tables = ("recovery_session_changes", "recovery_session_gaps")

    def triggers(connection: Connection, state: str) -> None:
        for table in tables:
            connection.exec_driver_sql(f"ALTER TABLE control.{table} {state} TRIGGER USER")

    with e.operator.begin() as connection:
        whole = connection.begin_nested()
        triggers(connection, "DISABLE")
        # The deleted relay is back as a copy of the head, between root and head.
        connection.execute(
            text("""
                INSERT INTO control.recovery_session_changes(change_id,ordinal,family,
                    subject,profile_sha256,mutation_xid,capsule,intent_receipt,terminal_receipt)
                OVERRIDING SYSTEM VALUE
                SELECT gen_random_uuid(),ordinal-1,family,subject,profile_sha256,
                    mutation_xid,capsule,intent_receipt,terminal_receipt
                FROM control.recovery_session_changes WHERE subject=:subject
                ORDER BY ordinal DESC LIMIT 1
            """),
            {"subject": job},
        )
        triggers(connection, "ENABLE")
        rows = connection.execute(
            text("""
                SELECT change_id,terminal_receipt->>'recordHash' AS record_hash
                FROM control.recovery_session_changes WHERE subject=:subject ORDER BY ordinal
            """),
            {"subject": job},
        ).all()
        assert len(rows) == 3
        for name, spoil in spoils.items():
            for index, row in enumerate(rows):
                outer = connection.begin_nested()
                triggers(connection, "DISABLE")
                connection.execute(text(spoil), {"subject": job} if ":subject" in spoil else {})
                triggers(connection, "ENABLE")
                batch = {
                    "kind": "session_change",
                    "keys": [row.change_id],
                    "hashes": [row.record_hash],
                    "operation": uuid4(),
                }
                connection.execute(SAVE, batch)
                if name == "none" and index == 1:
                    assert [item[1] for item in connection.execute(RECLAIM, batch)] == [32768]
                else:
                    _refused(connection, RECLAIM, batch, "premature_relay_reclaim")
                outer.rollback()
        whole.rollback()


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_custody_loss_at_a_continued_jobs_finish_falls_back_to_a_sticky_interruption(
    work_environment: WorkEnvironment,
) -> None:
    """W3 O: the finish is refused after a real dispatch and I1 commits a gap."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    prepared_session_driver(e, "continuation_finish_outage")
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "continued", boundary
    lose_custody_at_next_reservation(e)
    result = driver_result(e)
    continued, after = result["afterContinue"], result["afterFinishOutage"]
    assert (continued["job_state"], continued["session_active"]) == ("starting", True)
    assert continued["relays"] == continued["published"] == 1
    # No W3 relay: the mandatory interruption committed with a gap instead.
    assert (after["job_state"], after["session_state"]) == ("lost", "revoked")
    assert after["relays"] == after["published"] == 1 and after["gaps"] == 1
    assert result["gapKey"] == result["interruptKey"]
    # Holds stay and the task is not completed: execution is unknown.
    assert after["capacity"] == continued["capacity"]
    assert (after["lifecycle"], after["observation"]) == ("open", "unknown")
    assert result["continuedGuard"] == CHANNEL_DENIED
    journal.start_custodian()
    time.sleep(3)
    records = assert_restore_replays(e)
    # The gap is sticky until ticket 49: nothing is published after the fact.
    assert session_items(records, "job_finished") == []
    assert session_items(records, "job_finished", "intent") == []
    assert [
        item
        for item in records
        if item["record"]["data"].get("plan", {}).get("operation") == "job_interrupted"
    ] == []


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_a_continued_job_with_a_closed_gap_still_needs_a_signed_stop(
    work_environment: WorkEnvironment,
) -> None:
    """Close the gap as the operator of a planned stop, then stop from the signed start."""
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, _ = prepared_session_driver(e, "continuation_gapped")
    boundary = wait_session_driver(fixture, e.container, boundary=True)
    assert boundary["phase"] == "gapped", boundary
    administrator = create_pool(
        fixture.operator_settings().model_copy(update={"name": settings.database.name}),
        1,
        control=False,
    )
    try:
        with administrator.begin() as connection:
            connection.execute(text("SET LOCAL session_replication_role='replica'"))
            signed = closable_gaps(connection)
            assert signed is not None and signed.count == 1
            close_gaps(connection, signed)
    finally:
        administrator.dispose()
    release_session_boundary(fixture, e.container)
    result = driver_result(e)
    gapped, settled = result["gapped"], result["afterReconcile"]
    assert gapped["job_state"] == "lost" and gapped["gaps"] == 1
    assert result["refusedReconcile"] == ["journal_capture_pending", 503]
    # Only the signed stop releases the one running and the one return place.
    pending, running, returned = gapped["capacity"]
    assert settled["capacity"] == [pending + 1, running - 1, returned - 1]
    assert settled["job_state"] == "stopped" and settled["gaps"] == 0
    assert settled["relays"] == settled["published"] == 2
    assert result["afterRetry"] == settled and result["continuedGuard"] == CHANNEL_DENIED
    records = assert_restore_replays(e)
    (start,) = session_items(records, "job_continued")
    (stop,) = session_items(records, "job_stop_reconciled")
    assert stop["record"]["data"]["plan"]["parentHash"] == start["recordHash"]
    # The missed revocation is not made up afterwards.
    assert session_items(records, "job_interrupted") == []
