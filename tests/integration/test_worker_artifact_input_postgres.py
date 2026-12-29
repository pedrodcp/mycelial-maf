"""Exercise task-bound artifact dispatch with real identity and authority services.

The installed WorkerStore/received-transport seam is the same compatibility
boundary as the worker harness. Peer work and disclosure use real authenticated
services; neither original-owner claims nor task authority are replaced by doubles.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785

from mycelial.services.disclosure_broker import DisclosureOffer, InlineDisclosureStream
from mycelial.services.origins import RegisteredContent
from mycelial.services.recovery import CheckpointProfile, ExecutionRecovery
from mycelial.services.settings import ServiceFault
from mycelial.services.workers import WorkerStore
from mycelial.trusted_process import InstalledProcess, ProcessOutcome, StagedInput
from tests.integration.test_scheduling_postgres import owner
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    input_with_disclosure,
    request_with_disclosure,
    timestamp,
)
from tests.integration.test_workers_postgres import allocation_case as _allocation_case
from tests.integration.test_workers_postgres import authority_environment as _authority_environment
from tests.integration.test_workers_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_workers_postgres import install_worker, worker_harness
from tests.integration.test_workers_postgres import work_environment as _work_environment

work_environment = _work_environment
allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A19", "A52", "A55", "A76"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_WORKER_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real worker artifact-input qualification",
    ),
]

READER = """
import hashlib
from mycelial.worker_channel import JobChannel

channel = JobChannel.connect()
value = channel.input
if "checkpoint" in value:
    value = value["input"]
with channel.artifact(value["artifactRef"]) as stream:
    content = stream.read()
channel.result({"sha256": hashlib.sha256(content).hexdigest(), "size": len(content)})
"""


def receive_input(
    workers: WorkerStore,
    source: RegisteredContent,
    offer: DisclosureOffer,
    *,
    max_bytes: int,
) -> dict[str, Any]:
    """Install the same real recipient claim and per-chunk permission guard in every case."""
    received = workers.received
    assert received is not None
    recipient = workers.work.disclosures.recipient

    def current_disclosure() -> None:
        recipient.verify(offer)

    return received.receive(
        offer,
        InlineDisclosureStream(source.data, source.retention, current_disclosure),
        max_bytes=max_bytes,
    )


def artifact_task(
    e: WorkEnvironment,
    data: bytes,
    *,
    retention_seconds: int = 120,
    max_input_bytes: int | None = None,
    source: RegisteredContent | None = None,
) -> tuple[dict[str, Any], RegisteredContent, DisclosureOffer]:
    """Accept work and disclose its reference before separately offering artifact bytes."""
    if source is None:
        source = e.disclosure.origins.register_original(
            e.disclosure.case[2],
            uuid4(),
            data,
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(seconds=retention_seconds),
            allow_minimal_control=True,
        )
    if source.data != data:
        raise ValueError("fixture_source_bytes_mismatch")
    reference = {
        "ownerAgentId": e.disclosure.case[0].fixture.agent_id,
        "artifactId": str(source.artifact_id),
        "sha256": hashlib.sha256(data).hexdigest(),
    }
    message, permission = request_with_disclosure(
        e,
        accept_seconds=60,
        input_seconds=90,
        complete_seconds=150,
        constraints=None if max_input_bytes is None else {"maxInputBytes": max_input_bytes},
    )
    e.client.deliver(message, disclosure_receipt=permission)
    if e.provider_journal is not None:
        from tests.integration.test_recovery_provider_acceptance_postgres import published_decision

        decision = published_decision(e, UUID(message["payload"]["requestId"]))
    else:
        decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", decision
    task_id = UUID(decision["taskRef"]["taskId"])
    task = e.client.task(task_id)
    delivery, input_permission = input_with_disclosure(e, task, value={"artifactRef": reference})
    e.client.deliver(delivery, disclosure_receipt=input_permission)
    task = e.client.task(task_id)
    terms = task["acceptedTerms"]
    request = {
        "transferId": str(uuid4()),
        "actionId": str(uuid4()),
        "originRef": source.origin_ref,
        "senderAgentId": reference["ownerAgentId"],
        "recipientAgentId": e.settings.instance_id,
        "context": {
            "kind": "task",
            "taskRef": task["taskRef"],
            **{
                key: terms[key] for key in ("rootGoalRef", "requestId", "operationId", "completeBy")
            },
        },
        "dataSha256": reference["sha256"],
        "purpose": "task.input",
        "deleteBy": source.retention["deleteBy"],
        "completeBy": terms["completeBy"],
    }
    binding = {key: value for key, value in request.items() if key != "originRef"}
    binding["originRefs"] = source.retention["originRefs"]
    decisions = []
    for origin in binding["originRefs"]:
        decision = e.source.request(request | {"originRef": origin})
        decisions.append(
            {
                "originRef": origin,
                "disclosureId": decision["disclosureId"],
                "requestSha256": decision["requestSha256"],
            }
        )
    offer = DisclosureOffer(
        rfc8785.dumps(binding),
        rfc8785.dumps(decisions),
    )
    return task, source, offer


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "artifact_input": True}], indirect=True
)
def test_received_artifact_dispatch_is_bound_guarded_and_cleans_up(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo", source=READER)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    data = b"independently disclosed worker input\n"
    task, source, offer = artifact_task(e, data)
    identifier = UUID(task["taskRef"]["taskId"])
    fixture.docker("stop", "--time", "1", e.container)
    volume, staging = tmp_path / "received", tmp_path / "staging"
    volume.mkdir(mode=0o700)
    staging.mkdir(mode=0o700)
    with worker_harness(e, settings, artifact_root=volume, staging_root=staging) as workers:
        with pytest.raises(ServiceFault, match="received_input_missing"):
            workers.prepare(identifier)
        assert workers.received is not None

        def current_original() -> None:
            workers.work.disclosures.recipient.verify(offer)

        without_deadline = {
            key: value for key, value in source.retention.items() if key != "deleteBy"
        }
        for invalid in (
            without_deadline,
            source.retention | {"deleteBy": "invalid"},
            source.retention | {"deleteBy": 1},
        ):
            with pytest.raises(ServiceFault) as refused:
                workers.received.receive(
                    offer,
                    InlineDisclosureStream(data, invalid, current_original),
                    max_bytes=65536,
                )
            assert (refused.value.code, refused.value.status) == ("invalid_request", 400)
        assert list(volume.iterdir()) == []
        receipt = receive_input(workers, source, offer, max_bytes=65536)
        session, handler, job, value = workers.prepare(identifier)
        assert job["inputRefs"] == [receipt["artifactRef"]]
        assert job["completeBy"] == timestamp(datetime.fromisoformat(receipt["deleteBy"]))
        assert datetime.fromisoformat(job["completeBy"]) < datetime.fromisoformat(
            task["acceptedTerms"]["completeBy"]
        )
        with workers.store.pools.ordinary.begin() as connection:
            context = workers.context(connection, session)
            assert context.job["inputRefs"] == job["inputRefs"]
            assert context.allowed_content_refs == ()
        workers.run_prepared(session, handler, job, value)
        assert workers.owner_read(owner(e), identifier)["lifecycle"] == "completed"
        assert json.loads(workers.owner_read(owner(e), identifier, result=True)) == {
            "sha256": "109b6fc6359e5ea2dfb8b7874fe306b3a4a389b60f46aa7dc97c953d13cf5386",
            "size": 37,
        }
        assert workers.staging is not None and workers.staging.reserved == 0
        assert list(staging.iterdir()) == []


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "artifact_input": True}], indirect=True
)
@pytest.mark.parametrize("bound", ["contract", "request", "agent_budget"])
def test_dispatch_enforces_artifact_bounds_and_the_agent_staging_budget(
    work_environment: WorkEnvironment, tmp_path: Path, bound: str
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo", source=READER)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    data = b"x" * (65537 if bound == "contract" else 2048)
    task, source, offer = artifact_task(
        e, data, max_input_bytes=1024 if bound == "request" else None
    )
    identifier = UUID(task["taskRef"]["taskId"])
    fixture.docker("stop", "--time", "1", e.container)
    volume, staging = tmp_path / "received", tmp_path / "staging"
    volume.mkdir(mode=0o700)
    staging.mkdir(mode=0o700)
    with worker_harness(e, settings, artifact_root=volume, staging_root=staging) as workers:
        receive_input(workers, source, offer, max_bytes=65537)
        if bound == "agent_budget":
            prepared = workers.prepare(identifier)
            assert workers.staging is not None
            # Occupy the public reservation boundary as another staged job would.
            with workers.staging.reserve(workers.staging.limit):
                workers.run_prepared(*prepared)
            assert workers.owner_read(owner(e), identifier)["outcomeReason"] == "busy"
        else:
            with pytest.raises(ServiceFault, match="artifact_input_too_large"):
                workers.prepare(identifier)
        assert workers.owner_read(owner(e), identifier)["executionObservation"]["state"] == (
            "not_started"
        )
        assert workers.staging is not None and workers.staging.reserved == 0
        assert list(staging.iterdir()) == []
        capacity = workers.scheduler.read(owner(e))
        assert capacity["runningUsed"] == 0 and capacity["returnReservations"] == 0


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "artifact_input": True}], indirect=True
)
@pytest.mark.parametrize("ending", ["cancel", "expiry"])
def test_dispatch_releases_staging_after_owner_cancel_or_input_deadline(
    work_environment: WorkEnvironment, tmp_path: Path, ending: str
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    marker = tmp_path / "input-read"
    pause = (
        f"from pathlib import Path\nimport time\nPath({str(marker)!r}).touch()\ntime.sleep(300)\n"
    )
    settings, registration = install_worker(
        e, "echo", source=READER.replace("channel.result(", pause + "channel.result(")
    )
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    task, source, offer = artifact_task(e, b"private running input")
    identifier = UUID(task["taskRef"]["taskId"])
    fixture.docker("stop", "--time", "1", e.container)
    volume, staging = tmp_path / "received", tmp_path / "staging"
    volume.mkdir(mode=0o700)
    staging.mkdir(mode=0o700)
    with worker_harness(e, settings, artifact_root=volume, staging_root=staging) as workers:
        receive_input(workers, source, offer, max_bytes=65536)
        prepared = workers.prepare(identifier)
        identity = owner(e)
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(workers.run_prepared, *prepared)
            until = time.monotonic() + 45
            while not marker.exists() and not future.done() and time.monotonic() < until:
                time.sleep(0.05)
            assert marker.exists(), "handler must read the staged input before stopping"
            assert (staging / prepared[2]["jobId"] / "artifacts").is_dir()
            if ending == "cancel":
                current = workers.owner_read(identity, identifier)
                workers.work.cancellation.command(
                    identity,
                    identifier,
                    rfc8785.dumps(
                        {
                            "commandId": str(uuid4()),
                            "taskId": str(identifier),
                            "expectedRevision": current["revision"],
                            "command": "cancel",
                            "reasonCode": "owner_cancelled",
                        }
                    ),
                )
            future.result(timeout=150)
        stopped = workers.owner_read(identity, identifier)
        expected = "cancelled" if ending == "cancel" else "failed"
        assert stopped["lifecycle"] == expected, stopped
        if ending == "cancel":
            assert stopped["cancellation"]["state"] == "confirmed"
        assert stopped["externalEffectState"] == "none"
        assert workers.staging is not None and workers.staging.reserved == 0
        assert list(staging.iterdir()) == []
        capacity = workers.scheduler.read(identity)
        assert capacity["runningUsed"] == 0 and capacity["returnReservations"] == 0


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "artifact_input": True}], indirect=True
)
@pytest.mark.parametrize("expired", [False, True])
def test_checkpoint_continuation_restages_only_unexpired_received_input(
    work_environment: WorkEnvironment, tmp_path: Path, expired: bool
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo", source=READER)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    task, source, offer = artifact_task(e, b"independently disclosed worker input\n")
    identifier = UUID(task["taskRef"]["taskId"])
    fixture.docker("stop", "--time", "1", e.container)
    volume, staging = tmp_path / "received", tmp_path / "staging"
    volume.mkdir(mode=0o700)
    staging.mkdir(mode=0o700)
    with worker_harness(e, settings, artifact_root=volume, staging_root=staging) as workers:
        receipt = receive_input(workers, source, offer, max_bytes=65536)
        received = workers.received
        assert received is not None
        session, handler, job, value = workers.prepare(identifier)
        recovery = ExecutionRecovery(workers, compatibility_only=True)
        profile = CheckpointProfile(registration["handlerRef"], {"const": {"next": 2}})
        checkpoint = recovery.checkpoint(session, {"next": 2}, profile)
        assert isinstance(handler.process, InstalledProcess)
        staged = StagedInput(
            receipt["artifactRef"],
            receipt["sourceRef"],
            receipt["sizeBytes"],
            lambda: received.open_for_task(
                identifier, receipt["sourceRef"], lambda: workers.guard(session)
            ),
        )
        observed = workers.runner.run(
            handler.process, job, value, guard=lambda: workers.guard(session), inputs=[staged]
        )
        assert observed.execution == "completed"
        assert list(staging.iterdir()) == []
        workers.return_pending(
            session, ProcessOutcome("stopped", worker_instance=observed.worker_instance)
        )
        if expired:
            until = datetime.fromisoformat(receipt["deleteBy"])
            while datetime.now(UTC) < until:
                time.sleep(0.05)
            with pytest.raises(ServiceFault, match="checkpoint_unavailable"):
                recovery.continue_checkpoint(identifier, UUID(checkpoint["checkpointId"]), profile)
            assert workers.staging is not None and workers.staging.reserved == 0
            assert list(staging.iterdir()) == []
            return
        resumed = recovery.continue_checkpoint(
            identifier, UUID(checkpoint["checkpointId"]), profile
        )
        assert resumed[2]["jobId"] != job["jobId"]
        assert resumed[2]["attemptId"] == job["attemptId"]
        assert resumed[2]["generation"] == job["generation"] + 1
        assert resumed[2]["inputRefs"] == job["inputRefs"]
        assert resumed[2]["completeBy"] == job["completeBy"]
        with pytest.raises(ServiceFault, match="job_authority_unavailable"):
            workers.guard(session)
        workers.run_prepared(*resumed)
        assert workers.owner_read(owner(e), identifier)["lifecycle"] == "completed"
        assert json.loads(workers.owner_read(owner(e), identifier, result=True)) == {
            "sha256": "109b6fc6359e5ea2dfb8b7874fe306b3a4a389b60f46aa7dc97c953d13cf5386",
            "size": 37,
        }
        assert workers.staging is not None and workers.staging.reserved == 0
        assert list(staging.iterdir()) == []
