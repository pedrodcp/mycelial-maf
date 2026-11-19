"""Exercise stopping through real authenticated services and the installed worker seam."""

from __future__ import annotations

import os
import platform
import time
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest
import rfc8785

from mycelial.identity import create_dpop_proof
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.services.worker_client import WorkerClient
from mycelial.services.workers import WorkerStore
from mycelial.trusted_process import InstalledProcess, ProcessOutcome, StagedInput, TrustedProcess
from tests.integration.test_scheduling_postgres import owner, task
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    input_with_disclosure,
    request_with_disclosure,
)
from tests.integration.test_workers_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_workers_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_workers_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_workers_postgres import install_worker, worker_harness
from tests.integration.test_workers_postgres import (
    work_environment as work_environment,
)
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A07", "A28", "A43", "A54", "A57", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_CANCELLATION_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real cancellation component qualification",
    ),
]


def command(identifier: UUID, revision: int, *, command_id: UUID | None = None) -> bytes:
    return rfc8785.dumps(
        dict(
            commandId=str(command_id or uuid4()),
            taskId=str(identifier),
            expectedRevision=revision,
            command="cancel",
            reasonCode="owner_cancelled",
        )
    )


def wait_cancel(client: WorkerClient, identifier: UUID) -> dict[str, Any]:
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        result = client.task(identifier)
        if result["cancellation"]["state"] in {"confirmed", "unconfirmed"}:
            return result
        time.sleep(0.5)
    raise AssertionError("stop observation did not settle within the component budget")


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_owner_pending_cancel_is_revision_bound_and_never_reopens(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    identifier = task(e, ready=False)
    client = WorkerClient(
        e.settings.control_origin, UUID(e.settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        before = client.task(identifier)
        uri = f"{client.base}/{identifier}/commands"
        token = e.requester.fetch_token("peer:task:cancel")
        proof = create_dpop_proof(e.requester.proof_key, "POST", uri, access_token=token.value)
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=5) as unauthorized:
            response = unauthorized.post(
                uri,
                content=command(identifier, before["revision"]),
                headers={
                    "Authorization": f"DPoP {token.value}",
                    "DPoP": proof,
                    "Content-Type": "application/json",
                },
            )
        assert response.status_code in {401, 403}
        delivery, permission = input_with_disclosure(e, before)
        cmd = uuid4()
        requested = client.cancel(identifier, before["revision"], command_id=cmd)
        assert requested["cancellation"]["state"] == "requested"
        assert requested["cancellation"]["reason"] == "owner_cancelled"
        assert client.cancel(identifier, before["revision"], command_id=cmd) == requested
        with pytest.raises(ServiceFault, match="invalid_request"):
            client.cancel(identifier, before["revision"], command_id=cmd, reason="changed")
        with pytest.raises(ServiceFault, match="conflict"):
            client.cancel(identifier, before["revision"], command_id=uuid4())
        with pytest.raises(ServiceFault, match="not_found"):
            client.cancel(uuid4(), 0, command_id=uuid4())
        with pytest.raises(ServiceFault, match="content_expired"):
            e.client.deliver(delivery, disclosure_receipt=permission)
        settled = wait_cancel(client, identifier)
        assert settled["lifecycle"] == "cancelled"
        assert settled["executionObservation"]["state"] == "not_started"
        assert settled["externalEffectState"] == "none"
        assert client.capacity()["pendingUsed"] == 0
        fixture.docker("stop", "--time", "1", e.container)
        e.container = start_service(fixture, e.settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        assert client.task(identifier)["lifecycle"] == "cancelled"
    finally:
        client.close()


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_requester_cancel_uses_recorded_relationship_and_receipt_is_not_stop(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    identifier = task(e, ready=False)
    template, _ = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    template.update(kind="task.cancel", messageId=str(uuid4()))
    template["payload"] = {
        "taskRef": {"agentId": e.settings.instance_id, "taskId": str(identifier)}
    }
    # Requester labels cannot forge provider deadline evidence.
    template["payload"]["reason"] = "deadline_elapsed"
    with pytest.raises(ServiceFault, match="invalid_request"):
        e.client.deliver(template)
    template["payload"]["reason"] = "requester_cancelled"
    receipt = e.client.deliver(template)
    assert receipt["state"] == "recorded"
    assert e.client.deliver(template) == receipt
    template["messageId"] = str(uuid4())
    template["payload"]["taskRef"]["taskId"] = str(uuid4())
    with pytest.raises(ServiceFault, match="not_found"):
        e.client.deliver(template)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        view = e.client.task(identifier)
        if view["lifecycle"] == "cancelled":
            break
        time.sleep(0.5)
    assert view["cancellation"]["state"] == "confirmed"
    assert view["cancellation"]["reason"] == "requester_cancelled"
    assert view["lifecycle"] == "cancelled"


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_cancel_fences_queued_launch_and_unknown_stop_retains_capacity(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    first, second, at_dispatch = task(e), task(e), task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    identity = owner(e)
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        queued = workers.prepare(first)
        unknown = workers.prepare(second)
        for identifier in (first, second):
            view = workers.owner_read(identity, identifier)
            requested = workers.work.cancellation.command(
                identity, identifier, command(identifier, view["revision"])
            )
            assert requested["cancellation"]["state"] == "requested"
        with pytest.raises(ServiceFault, match="task_stop_requested"):
            workers.guard(queued[0])
        with pytest.raises(ServiceFault, match="task_stop_requested"):
            workers.prepare(first)
        workers.run_prepared(*queued)
        assert workers.owner_read(identity, first)["lifecycle"] == "cancelled"
        # An unattested worker report cannot release a slot.
        with pytest.raises(ServiceFault, match="supervisor_stop_unknown"):
            workers.finish(unknown[0], ProcessOutcome("stopped"), "absent")
        workers.interrupted(unknown[0].job_id)
        assert workers.owner_read(identity, second)["cancellation"]["state"] == "unconfirmed"
        capacity = workers.scheduler.read(identity)
        assert (
            capacity["runningUsed"]
            == capacity["returnReservations"]
            == capacity["uncertainRunning"]
            == 1
        )

        class CancelAtDispatch(TrustedProcess):
            """Place an actual owner command at the installed process boundary."""

            def run(
                self,
                handler: InstalledProcess,
                job: dict[str, Any],
                value: Any,
                *,
                guard: Callable[[], None] | None = None,
                action: Callable[[dict[str, Any]], Any] | None = None,
                inputs: Sequence[StagedInput] = (),
                constraints: dict[str, Any] | None = None,
            ) -> ProcessOutcome:
                current = workers.owner_read(identity, at_dispatch)
                workers.work.cancellation.command(
                    identity, at_dispatch, command(at_dispatch, current["revision"])
                )
                return super().run(
                    handler,
                    job,
                    value,
                    guard=guard,
                    action=action,
                    inputs=inputs,
                    constraints=constraints,
                )

        workers.runner = CancelAtDispatch()
        workers.execute(at_dispatch)
        never_started = workers.owner_read(identity, at_dispatch)
        assert never_started["lifecycle"] == "cancelled"
        assert never_started["executionObservation"]["state"] == "not_started"
        assert workers.scheduler.read(identity)["runningUsed"] == 1
        restarted = WorkerStore(workers.work, WorkerCatalog(settings.worker_catalog))
        try:
            restarted.interrupted()
            assert (
                restarted.owner_read(identity, second)["executionObservation"]["state"] == "unknown"
            )
            assert restarted.scheduler.read(identity)["runningUsed"] == 1
        finally:
            restarted.close()


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_running_cancel_and_late_completion_cannot_override_stop(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "slow")
    identifier = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    identity = owner(e)
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        prepared = workers.prepare(identifier)
        with ThreadPoolExecutor(max_workers=1) as executor:
            running = executor.submit(workers.run_prepared, *prepared)
            time.sleep(1)
            view = workers.owner_read(identity, identifier)
            workers.work.cancellation.command(
                identity, identifier, command(identifier, view["revision"])
            )
            running.result(timeout=20)
        assert workers.owner_read(identity, identifier)["lifecycle"] == "cancelled"
        assert workers.scheduler.read(identity)["runningUsed"] == 0
        with pytest.raises(ServiceFault, match="job_authority_unavailable"):
            workers.finish(
                prepared[0],
                ProcessOutcome("completed", {"late": True}, worker_instance="stale"),
                "passed",
            )
        assert workers.owner_read(identity, identifier)["lifecycle"] == "cancelled"


@pytest.mark.parametrize("work_environment", [60], indirect=True)
@pytest.mark.parametrize("ready", [False, True])
def test_input_and_capacity_waits_expire_under_original_deadline(
    work_environment: WorkEnvironment,
    ready: bool,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    # Real disclosure and admission exceeded the old ten-second setup window
    # on the component VM. Set the original terms before sending; this test
    # measures expiry of accepted work, not reference-host admission latency.
    message, permission = request_with_disclosure(
        e, accept_seconds=30, input_seconds=40, complete_seconds=45
    )
    e.client.deliver(message, disclosure_receipt=permission)
    accepted = decided(e, UUID(message["payload"]["requestId"]))
    assert accepted["decision"] == "accepted", accepted.get("decline", accepted["decision"])
    identifier = UUID(accepted["taskRef"]["taskId"])
    original = e.client.task(identifier)["acceptedTerms"]["completeBy"]
    if ready:
        delivery, permission = input_with_disclosure(e, e.client.task(identifier))
        e.client.deliver(delivery, disclosure_receipt=permission)
    deadline = time.monotonic() + 55
    while time.monotonic() < deadline:
        view = e.client.task(identifier)
        if view["lifecycle"] == "expired" and view["cancellation"]["state"] == "confirmed":
            break
        time.sleep(0.7)
    assert view["lifecycle"] == "expired"
    assert view["acceptedTerms"]["completeBy"] == original
    assert view["cancellation"]["state"] == "confirmed"
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, e.settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    assert e.client.task(identifier)["lifecycle"] == "expired"
