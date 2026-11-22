"""Continue a captured checkpoint and capture the continued job's chain (ticket 47 WP2).

Rows K1, K2, W1-W4 and K4 for W2 checkpoints (decision 40) of the session
matrix through the public installed seams
(``ExecutionRecovery.checkpoint/continue_checkpoint``, ``WorkerStore.prepare,
replace_session, return_pending, run_prepared``) against real PostgreSQL at
schema 80 and the provider's independent custody. The first job keeps ticket
31's capture; the continuation upsert replaces the task's job only after the
identical stopped/revoked archive, which the v0080 guard checks.

These cases are not run by default: they need the Docker service rig and set
``MYCELIAL_RECOVERY_SESSION_INTEGRATION=1``.
"""

from __future__ import annotations

import os
import platform
import time
from typing import Any
from uuid import UUID, uuid4, uuid5

import pytest
from sqlalchemy import text

from mycelial.services.operator import configure_retention
from mycelial.services.recovery import CheckpointProfile, ExecutionRecovery
from mycelial.services.recovery_worker_checkpoint import (
    checkpoint_removals_pending,
    publish_checkpoint_removals,
)
from mycelial.services.settings import ServiceFault
from mycelial.trusted_process import InstalledProcess, ProcessOutcome
from tests.integration.test_recovery_worker_session_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_recovery_worker_session_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_recovery_worker_session_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_recovery_worker_session_postgres import (
    work_environment as work_environment,
)
from tests.integration.test_scheduling_postgres import owner, task
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_workers_postgres import install_worker, worker_harness
from tools.recovery_journal_records_fixture import read_record_page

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
}
_SCHEMA = {
    "type": "object",
    "properties": {"next": {"type": "integer", "minimum": 1}},
    "required": ["next"],
    "additionalProperties": False,
}


def _session_commits(journal: Any, operation: str) -> list[dict[str, Any]]:
    records = read_record_page(journal, after_sequence=0, limit=256)["records"]
    return [
        item["record"]["data"]
        for item in records
        if item["record"]["phase"] == "commit"
        and item["record"]["data"].get("kind") == "session_changed"
        and item["record"]["data"]["plan"]["operation"] == operation
    ]


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_captured_continuation_publishes_k1_and_its_chain_before_use(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, registration = install_worker(e, "echo")
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        recovery = ExecutionRecovery(workers, compatibility_only=True)
        profile = CheckpointProfile(registration["handlerRef"], _SCHEMA)
        session, handler, job, value = workers.prepare(identifier)
        checkpoint = recovery.checkpoint(session, {"next": 2}, profile)
        checkpoint_id = UUID(checkpoint["checkpointId"])
        # K2: no continuation before the first job's published stop.
        with pytest.raises(ServiceFault, match="supervisor_stop_unknown"):
            recovery.continue_checkpoint(identifier, checkpoint_id, profile)
        assert isinstance(handler.process, InstalledProcess)
        observed = workers.runner.run(handler.process, job, value)
        workers.return_pending(
            session, ProcessOutcome("stopped", worker_instance=observed.worker_instance)
        )
        # K1 through the public path: the v0080 guard accepts the upsert
        # because the old row was archived identical and stopped/revoked.
        resumed = recovery.continue_checkpoint(identifier, checkpoint_id, profile)
        continued_session, _, continued_job, continued_value = resumed
        assert continued_job["jobId"] != job["jobId"]
        assert continued_job["attemptId"] == job["attemptId"]
        assert continued_job["generation"] == 2
        assert continued_job["completeBy"] <= job["completeBy"]
        assert continued_value == {"input": value, "checkpoint": {"next": 2}}
        with e.operator.begin() as connection:
            archived = (
                connection.execute(
                    text("SELECT job,session FROM control.worker_history WHERE job_id=:id"),
                    {"id": UUID(job["jobId"])},
                )
                .mappings()
                .one()
            )
            assert archived["job"]["state"] == "stopped"
            assert archived["session"]["state"] == "revoked"
            current = connection.execute(
                text("SELECT job_id FROM control.worker_jobs WHERE task_id=:task"),
                {"task": identifier},
            ).scalar_one()
            assert str(current) == continued_job["jobId"]
            consumed = connection.execute(
                text("SELECT consumed FROM control.worker_checkpoints WHERE checkpoint_id=:id"),
                {"id": checkpoint_id},
            ).scalar_one()
            assert consumed is True
            relay = connection.execute(
                text(
                    "SELECT terminal_receipt IS NOT NULL FROM control.recovery_session_changes "
                    "WHERE change_id=:key"
                ),
                {"key": uuid5(checkpoint_id, "continuation")},
            ).scalar_one()
            assert relay is True  # published before the channel was returned
        roots = _session_commits(journal, "job_continued")
        assert len(roots) == 1
        facts = roots[0]["plan"]["continuation"]
        assert facts["previousJobId"] == job["jobId"]
        assert facts["checkpointId"] == str(checkpoint_id)
        assert facts["attemptId"] == job["attemptId"]
        assert facts["completeBy"] == continued_job["completeBy"]
        # A consumed checkpoint is never continued twice.
        with pytest.raises(ServiceFault):
            recovery.continue_checkpoint(identifier, checkpoint_id, profile)
        # The old channel stays dead.
        with pytest.raises(ServiceFault):
            workers.guard(session)
        # W1: replacement of the continued channel is published before return.
        replaced = workers.replace_session(continued_session)
        assert replaced.generation == 3
        with pytest.raises(ServiceFault):
            workers.guard(continued_session)
        assert len(_session_commits(journal, "session_replaced")) == 1
        # W2: a continued job's checkpoint is a checkpoint_saved change; an
        # exact retry returns the same checkpoint without a second charge.
        saved = recovery.checkpoint(replaced, {"next": 3}, profile)
        assert recovery.checkpoint(replaced, {"next": 3}, profile) == saved
        assert len(_session_commits(journal, "checkpoint_saved")) == 1
        # W3: the continued job finishes through run_prepared with one
        # published job_finished change before completion is acknowledged.
        workers.run_prepared(replaced, handler, continued_job, continued_value)
        assert workers.owner_read(owner(e), identifier)["lifecycle"] == "completed"
        finished = _session_commits(journal, "job_finished")
        assert len(finished) == 1
        before = finished[0]["plan"]["before"]
        # Decision 9: the before-state is the untracked W6 running row.
        assert before["jobState"] == "running" and before["generation"] == 3
        assert finished[0]["after"]["stopEvidence"]["generation"] == 3
        assert recovery.read(owner(e), identifier)["mode"] == "continue_checkpoint"


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_a_continued_job_returns_and_continues_again_from_its_own_checkpoint(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, registration = install_worker(e, "echo")
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        recovery = ExecutionRecovery(workers, compatibility_only=True)
        profile = CheckpointProfile(registration["handlerRef"], _SCHEMA)
        session, handler, job, value = workers.prepare(identifier)
        first = UUID(recovery.checkpoint(session, {"next": 2}, profile)["checkpointId"])
        assert isinstance(handler.process, InstalledProcess)
        observed = workers.runner.run(handler.process, job, value)
        workers.return_pending(
            session, ProcessOutcome("stopped", worker_instance=observed.worker_instance)
        )
        second_session, _, second_job, _ = recovery.continue_checkpoint(identifier, first, profile)
        second = UUID(recovery.checkpoint(second_session, {"next": 3}, profile)["checkpointId"])
        # K2: a continued job's checkpoint needs that job's published stop.
        with pytest.raises(ServiceFault, match="supervisor_stop_unknown"):
            recovery.continue_checkpoint(identifier, second, profile)
        # W4: return the continued job to its reserved pending place.
        workers.return_pending(
            second_session, ProcessOutcome("stopped", worker_instance=observed.worker_instance)
        )
        returned = _session_commits(journal, "job_returned")
        assert len(returned) == 1
        assert returned[0]["after"]["capacity"]["pending"] == (
            returned[0]["plan"]["before"]["capacity"]["pending"] + 1
        )
        third = recovery.continue_checkpoint(identifier, second, profile)
        assert third[2]["generation"] == 3
        assert third[2]["attemptId"] == job["attemptId"] == second_job["attemptId"]
        roots = _session_commits(journal, "job_continued")
        assert [root["plan"]["continuation"]["previousJobId"] for root in roots] == [
            job["jobId"],
            second_job["jobId"],
        ]
        workers.run_prepared(*third)
        assert workers.owner_read(owner(e), identifier)["lifecycle"] == "completed"


def _session_items(journal: Any, kind: str) -> list[dict[str, Any]]:
    """Read committed records of one kind with their record hashes (bounded)."""
    found: list[dict[str, Any]] = []
    after = 0
    for _ in range(64):
        records = read_record_page(journal, after_sequence=after, limit=64)["records"]
        found += [
            item
            for item in records
            if item["record"]["phase"] == "commit" and item["record"]["data"].get("kind") == kind
        ]
        if len(records) < 64:
            return found
        after = records[-1]["record"]["sequence"]
    raise AssertionError("journal_fixture_record_limit")


@pytest.mark.parametrize("work_environment", [_ENVIRONMENT], indirect=True)
def test_a_continued_jobs_checkpoint_removal_binds_its_w2_creation(
    work_environment: WorkEnvironment,
) -> None:
    """K4 for W2 (decision 40): a consumed and an unconsumed W2 checkpoint's removal."""
    e = work_environment
    fixture, journal = e.disclosure.case[0].fixture, e.provider_journal
    assert journal is not None
    settings, registration = install_worker(e, "echo")
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        recovery = ExecutionRecovery(workers, compatibility_only=True)
        profile = CheckpointProfile(registration["handlerRef"], _SCHEMA)
        session, handler, job, value = workers.prepare(identifier)
        first = UUID(recovery.checkpoint(session, {"next": 2}, profile)["checkpointId"])
        assert isinstance(handler.process, InstalledProcess)
        observed = workers.runner.run(handler.process, job, value)
        stopped = ProcessOutcome("stopped", worker_instance=observed.worker_instance)
        workers.return_pending(session, stopped)
        second_session, _, _, _ = recovery.continue_checkpoint(identifier, first, profile)
        consumed = UUID(recovery.checkpoint(second_session, {"next": 3}, profile)["checkpointId"])
        workers.return_pending(second_session, stopped)
        third = recovery.continue_checkpoint(identifier, consumed, profile)
        kept = UUID(recovery.checkpoint(third[0], {"next": 4}, profile)["checkpointId"])
        saved = {
            item["record"]["data"]["plan"]["subjectId"]: item
            for item in _session_items(journal, "session_changed")
            if item["record"]["data"]["plan"]["operation"] == "checkpoint_saved"
        }
        assert set(saved) == {str(consumed), str(kept)}
        k1 = {
            item["record"]["data"]["plan"]["continuation"]["checkpointId"]: item
            for item in _session_items(journal, "session_changed")
            if item["record"]["data"]["plan"]["operation"] == "job_continued"
        }
        with e.operator.begin() as connection:
            stored: dict[str, int] = dict(
                connection.execute(
                    text(
                        "SELECT checkpoint_id::text,octet_length(content) "
                        "FROM payload.worker_checkpoints"
                    )
                ).all()
            )
        # A genuine retention restriction shortens every bound; cleanup removes
        # the state and never waits for custody. The test writes no custody.
        with e.operator.begin() as connection:
            configure_retention(
                connection, settings.model_copy(update={"knowledge_retention_seconds": 1})
            )
        time.sleep(2)
        with workers.store.pools.ordinary.begin() as connection:
            connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
        assert checkpoint_removals_pending(workers.store) is True
        publish_checkpoint_removals(workers.store)
        assert checkpoint_removals_pending(workers.store) is False
        removals = {
            item["record"]["data"]["checkpointId"]: item["record"]["data"]
            for item in _session_items(journal, "worker_checkpoint_state_removed")
        }
        # The first job's ticket 31 checkpoint and both W2 checkpoints.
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
        # An exact retry publishes nothing new and recreates no creation.
        publish_checkpoint_removals(workers.store)
        assert len(_session_items(journal, "worker_checkpoint_state_removed")) == 3
        with e.operator.begin() as connection:
            markers = connection.execute(
                text("SELECT count(*) FROM control.recovery_worker_checkpoint_removals")
            ).scalar_one()
        assert markers == 3
        # A removed W2 checkpoint can never be continued.
        with pytest.raises(ServiceFault):
            recovery.continue_checkpoint(identifier, kept, profile)
