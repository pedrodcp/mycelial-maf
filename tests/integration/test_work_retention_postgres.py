"""Exercise task/input/result retention without rewriting execution or replay history."""

from __future__ import annotations

import json
import os
import platform
import time
from uuid import uuid4

import pytest

from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.services.workers import WorkerStore
from mycelial.trusted_process import InstalledProcess
from tests.integration.test_scheduling_postgres import owner, task
from tests.integration.test_work_postgres import WorkEnvironment
from tests.integration.test_workers_postgres import (
    allocation_case,
    authority_environment,
    disclosure_environment,
    install_worker,
    work_environment,
    worker_harness,
)

__all__ = ["allocation_case", "authority_environment", "disclosure_environment", "work_environment"]
pytestmark = [
    pytest.mark.acceptance("A19", "A76", "A77"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RETENTION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real PostgreSQL/Keycloak worker retention qualification",
    ),
]


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_result_clock_survives_restart_and_expiry_preserves_task_history(
    work_environment: WorkEnvironment,
) -> None:
    from sqlalchemy import text

    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    settings = settings.model_copy(update={"result_retention_seconds": 5})
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    identity = owner(e)
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        session, handler, job, value = workers.prepare(identifier)
        assert isinstance(handler.process, InstalledProcess)
        completed = workers.runner.run(handler.process, job, value)
        assert completed.execution == "completed"
        workers.finish(session, completed, "passed")
        assert json.loads(workers.owner_read(identity, identifier, result=True)) == {
            "message": "hello"
        }
        restarted = WorkerStore(workers.work, WorkerCatalog(settings.worker_catalog))
        try:
            assert restarted.owner_read(identity, identifier)["lifecycle"] == "completed"
            assert json.loads(restarted.owner_read(identity, identifier, result=True)) == {
                "message": "hello"
            }
            time.sleep(5.1)
            with pytest.raises(ServiceFault, match="content_expired"):
                restarted.owner_read(identity, identifier, result=True)
            state = restarted.owner_read(identity, identifier)
            assert state["lifecycle"] == "completed" and "resultRef" in state
            assert state["executionObservation"]["state"] == "completed"
            capacity = restarted.scheduler.read(identity)
            capacity.pop("observedAt")
            with workers.store.pools.ordinary.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT 1 FROM payload.worker_results WHERE task_id=:id"),
                        {"id": identifier},
                    ).scalar_one()
                    == 1
                )
                connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
                assert (
                    connection.execute(
                        text("SELECT 1 FROM payload.worker_results WHERE task_id=:id"),
                        {"id": identifier},
                    ).scalar_one_or_none()
                    is None
                )
                proof = connection.execute(
                    text(
                        "SELECT delete_by,removed_at,payload_bytes_reclaimed "
                        "FROM control.retention_removals "
                        "WHERE kind='worker_result' AND record_key=:key"
                    ),
                    {"key": str(identifier)},
                ).one()
                assert proof.removed_at >= proof.delete_by and proof.payload_bytes_reclaimed > 0
            # Retrying cleanup cannot rewrite the deletion proof, reopen work,
            # free another capacity reservation or make the old result readable.
            with workers.store.pools.ordinary.begin() as connection:
                retried = (
                    connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)"))
                    .mappings()
                    .all()
                )
                assert not any(
                    row["kind"] == "worker_result" and row["record_key"] == str(identifier)
                    for row in retried
                )
                assert (
                    connection.execute(
                        text(
                            "SELECT delete_by,removed_at,payload_bytes_reclaimed "
                            "FROM control.retention_removals "
                            "WHERE kind='worker_result' AND record_key=:key"
                        ),
                        {"key": str(identifier)},
                    ).one()
                    == proof
                )
            assert restarted.owner_read(identity, identifier) == state
            after_capacity = restarted.scheduler.read(identity)
            after_capacity.pop("observedAt")
            assert after_capacity == capacity
            with pytest.raises(ServiceFault, match="content_expired"):
                restarted.owner_read(identity, identifier, result=True)
        finally:
            restarted.close()


@pytest.mark.parametrize("work_environment", [60], indirect=True)
@pytest.mark.parametrize("policy_source", ["runtime", "operator"])
def test_existing_input_cannot_run_after_owner_shortens_local_lifetime(
    work_environment: WorkEnvironment,
    policy_source: str,
) -> None:
    from sqlalchemy import text

    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    if policy_source == "runtime":
        settings = settings.model_copy(update={"input_retention_seconds": 1})
    with e.operator.begin() as connection:
        previous = connection.execute(
            text("SELECT input_seconds FROM control.retention_policy")
        ).scalar_one()
        if policy_source == "operator":
            connection.execute(text("UPDATE control.retention_policy SET input_seconds=1"))
    try:
        time.sleep(1.1)
        with worker_harness(e, settings) as workers:
            with pytest.raises(ServiceFault, match="task_stop_requested|job_authority_unavailable"):
                workers.prepare(identifier)
            state = workers.owner_read(owner(e), identifier)
            assert state["lifecycle"] == "expired"
            assert state["outcomeReason"] == "content_expired"
            assert state["executionObservation"]["state"] == "not_started"
            if policy_source == "operator":
                with e.operator.begin() as connection:
                    connection.execute(
                        text("UPDATE control.retention_policy SET input_seconds=:seconds"),
                        {"seconds": previous},
                    )
                # Increasing policy cannot reopen the terminal intent or replay input.
                assert workers.owner_read(owner(e), identifier)["lifecycle"] == "expired"
                with pytest.raises(ServiceFault):
                    workers.prepare(identifier)
    finally:
        with e.operator.begin() as connection:
            connection.execute(
                text("UPDATE control.retention_policy SET input_seconds=:seconds"),
                {"seconds": previous},
            )


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_registered_worker_input_reference_cannot_substitute_different_bytes(
    work_environment: WorkEnvironment,
) -> None:
    import hashlib
    from datetime import UTC, datetime, timedelta

    import rfc8785
    from sqlalchemy import text

    from mycelial.services.origins import OriginStore

    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    identity = owner(e)
    fixture.docker("stop", "--time", "1", e.container)
    reference = {"ownerAgentId": settings.instance_id, "artifactId": str(uuid4())}
    with worker_harness(e, settings, input_refs=lambda connection, row: (reference,)) as workers:
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET scopes=array_append(scopes,"
                    "'owner:artifact:manage') WHERE principal_id=:id"
                ),
                {"id": identity.principal_id},
            )
        value = rfc8785.dumps({"message": "substituted"})
        from uuid import UUID

        OriginStore(workers.store).register_task_derivation(
            identity,
            identifier,
            UUID(reference["artifactId"]),
            value,
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=5),
            allow_minimal_control=True,
        )
        reference["sha256"] = hashlib.sha256(value).hexdigest()
        with pytest.raises(ServiceFault, match="input_reference_mismatch"):
            workers.prepare(identifier)
        state = workers.owner_read(identity, identifier)
        assert state["lifecycle"] == "open"
        assert state["executionObservation"]["state"] == "not_started"


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_checkpoint_expiry_blocks_continuation_without_reopening_or_replay(
    work_environment: WorkEnvironment,
) -> None:
    from uuid import UUID

    from sqlalchemy import text

    from mycelial.services.recovery import CheckpointProfile, ExecutionRecovery
    from mycelial.trusted_process import ProcessOutcome

    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    settings = settings.model_copy(update={"knowledge_retention_seconds": 2})
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        recovery = ExecutionRecovery(workers, compatibility_only=True)
        profile = CheckpointProfile(registration["handlerRef"], {"type": "integer"})
        session, handler, job, value = workers.prepare(identifier)
        checkpoint = recovery.checkpoint(session, 2, profile)
        assert isinstance(handler.process, InstalledProcess)
        observed = workers.runner.run(handler.process, job, value)
        workers.return_pending(
            session, ProcessOutcome("stopped", worker_instance=observed.worker_instance)
        )
        time.sleep(2.1)
        with pytest.raises(ServiceFault, match="checkpoint_unavailable"):
            recovery.continue_checkpoint(identifier, UUID(checkpoint["checkpointId"]), profile)
        state = workers.owner_read(owner(e), identifier)
        assert state["lifecycle"] == "open"
        assert state["executionObservation"]["state"] == "stopped"

        identity = owner(e)
        capacity = workers.scheduler.read(identity)
        capacity.pop("observedAt")
        checkpoint_id = UUID(checkpoint["checkpointId"])
        with workers.store.pools.ordinary.begin() as connection:
            assert (
                connection.execute(
                    text("SELECT 1 FROM payload.worker_checkpoints WHERE checkpoint_id=:id"),
                    {"id": checkpoint_id},
                ).scalar_one()
                == 1
            )
            connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)")).all()
            assert (
                connection.execute(
                    text("SELECT 1 FROM payload.worker_checkpoints WHERE checkpoint_id=:id"),
                    {"id": checkpoint_id},
                ).scalar_one_or_none()
                is None
            )
            proof = connection.execute(
                text(
                    "SELECT delete_by,removed_at,payload_bytes_reclaimed "
                    "FROM control.retention_removals "
                    "WHERE kind='checkpoint' AND record_key=:key"
                ),
                {"key": str(checkpoint_id)},
            ).one()
            assert proof.removed_at >= proof.delete_by and proof.payload_bytes_reclaimed > 0
        with workers.store.pools.ordinary.begin() as connection:
            retried = (
                connection.execute(text("SELECT * FROM control.cleanup_expired_payloads(64)"))
                .mappings()
                .all()
            )
            assert not any(
                row["kind"] == "checkpoint" and row["record_key"] == str(checkpoint_id)
                for row in retried
            )
            assert (
                connection.execute(
                    text(
                        "SELECT delete_by,removed_at,payload_bytes_reclaimed "
                        "FROM control.retention_removals "
                        "WHERE kind='checkpoint' AND record_key=:key"
                    ),
                    {"key": str(checkpoint_id)},
                ).one()
                == proof
            )
        with pytest.raises(ServiceFault, match="checkpoint_unavailable"):
            recovery.continue_checkpoint(identifier, checkpoint_id, profile)
        assert workers.owner_read(identity, identifier) == state
        after_capacity = workers.scheduler.read(identity)
        after_capacity.pop("observedAt")
        assert after_capacity == capacity
