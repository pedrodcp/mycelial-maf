"""Verify capacity and owner ordering against real PostgreSQL and authenticated services."""

from __future__ import annotations

import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest
import rfc8785
from sqlalchemy import text

from mycelial.identity import create_dpop_proof
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.limits import reference_limits
from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from mycelial.trusted_process import ProcessOutcome
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    input_with_disclosure,
    request_with_disclosure,
)
from tests.integration.test_workers_postgres import allocation_case as _allocation_case
from tests.integration.test_workers_postgres import authority_environment as _authority_environment
from tests.integration.test_workers_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_workers_postgres import install_worker, worker_harness
from tests.integration.test_workers_postgres import work_environment as _work_environment
from tools.service_fixture import start_service

work_environment = _work_environment
allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A44", "A45", "A57", "A68", "A70"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_SCHEDULING_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real scheduling qualification",
    ),
]


def limits(e: WorkEnvironment, **changes: int) -> dict[str, Any]:
    profile = reference_limits()
    profile.update(
        name="scheduling-" + uuid4().hex,
        acceptanceSeconds=e.acceptance_seconds,
        inputDeliverySeconds=e.acceptance_seconds + 30,
    )
    profile.update(changes)
    e.policies.register("limits", profile, command_id=uuid4())
    previous = next(
        (
            x
            for x in e.policies.activations()["items"]
            if x["kind"] == "limits" and x["state"] == "active"
        ),
        None,
    )
    e.policies.change(
        "limits",
        definition_reference(profile),
        0 if previous is None else previous["revision"],
        command_id=uuid4(),
    )
    return profile


def task(
    e: WorkEnvironment,
    *,
    ready: bool = True,
    spoof_priority: bool = False,
    input_seconds: int = 60,
) -> UUID:
    message, permission = request_with_disclosure(
        e, accept_seconds=60, input_seconds=input_seconds, complete_seconds=180
    )
    if spoof_priority:
        message["payload"]["priority"] = 3
        with pytest.raises(ServiceFault, match="invalid_request"):
            e.client.deliver(message, disclosure_receipt=permission)
        del message["payload"]["priority"]
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", decision
    identifier = UUID(decision["taskRef"]["taskId"])
    if ready:
        delivery, permission = input_with_disclosure(e, e.client.task(identifier))
        e.client.deliver(delivery, disclosure_receipt=permission)
    return identifier


def owner(e: WorkEnvironment) -> AuthenticatedIdentity:
    # Explicit trusted compatibility identity, using the real registered owner.
    with e.operator.begin() as connection:
        principal = connection.execute(
            text(
                "SELECT principal_id FROM control.principals WHERE kind='owner_service' AND enabled"
            )
        ).scalar_one()
    return AuthenticatedIdentity(principal, UUID(e.settings.instance_id), "harness", "fresh")


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_admission_start_race_preserves_return_places_and_unknown_execution(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    limits(e, pendingTaskLimit=3, runningTaskLimit=1)
    tasks = [task(e) for _ in range(3)]
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    identity = owner(e)
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:

        def prepare(identifier: UUID) -> Any:
            for attempt in range(3):
                try:
                    return workers.prepare(identifier)
                except ServiceFault as error:
                    if error.code != "rate_limited" or attempt == 2:
                        return error.code
                    time.sleep(1)
            raise AssertionError("bounded prepare loop did not terminate")

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(executor.map(prepare, tasks[:2]))
        prepared = [result for result in results if not isinstance(result, str)]
        assert len(prepared) == 1
        assert "busy" in results
        capacity = workers.scheduler.read(identity)
        assert (
            capacity["pendingUsed"],
            capacity["returnReservations"],
            capacity["runningUsed"],
        ) == (2, 1, 1)
        session, handler, job, value = prepared[0]
        with pytest.raises(ServiceFault, match="supervisor_stop_unknown"):
            workers.return_pending(session, ProcessOutcome("stopped"))
        # The trusted process supervisor really observes exit. Returning this
        # nonterminal task keeps its job fence, so no code can be replayed.
        stopped = workers.runner.run(handler.process, job, value)
        workers.return_pending(
            session, ProcessOutcome("stopped", worker_instance=stopped.worker_instance)
        )
        returned = workers.scheduler.read(identity)
        assert (
            returned["pendingUsed"],
            returned["returnReservations"],
            returned["runningUsed"],
        ) == (3, 0, 0)
        with pytest.raises(ServiceFault, match="job_already_dispatched"):
            workers.prepare(UUID(job["context"]["taskRef"]["taskId"]))
        remaining = next(
            identifier
            for identifier in tasks
            if str(identifier) != job["context"]["taskRef"]["taskId"]
        )
        active = workers.prepare(remaining)[0]
        workers.interrupted(active.job_id)
        capacity = workers.scheduler.read(identity)
        assert (capacity["pendingUsed"], capacity["runningUsed"], capacity["uncertainRunning"]) == (
            2,
            1,
            1,
        )
        with pytest.raises(ServiceFault, match="busy"):
            workers.prepare(
                next(
                    identifier
                    for identifier in tasks
                    if identifier != remaining
                    and str(identifier) != job["context"]["taskRef"]["taskId"]
                )
            )
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        assert client.capacity()["uncertainRunning"] == 1
        assert client.capacity()["returnReservations"] == 1
    finally:
        client.close()
        fixture.docker("stop", "--time", "1", e.container)


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_scheduler_uses_owner_priority_skips_missing_input_and_rechecks_activation(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    blocked = task(e, ready=False)
    limits(e, priorityDefault=0, priorityCeiling=2, priorityAgeSeconds=1)
    low = task(e, spoof_priority=True)
    limits(e, priorityDefault=3)
    high = task(e)
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    identity = owner(e)
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        assert workers.scheduler.candidates() == [high, low]
        assert not workers.scheduler.read(identity, blocked)["ready"]
        assert workers.scheduler.read(identity, low)["basePriority"] == 0
        assert workers.scheduler.read(identity, high)["basePriority"] == 3
        for _ in range(4):
            time.sleep(1)
            assert workers.scheduler.candidates() == [high, low]
        assert workers.scheduler.read(identity, low)["effectivePriority"] == 2
        workers.execute(high)
        assert workers.owner_read(identity, high)["lifecycle"] == "completed"
        assert workers.scheduler.read(identity)["runningUsed"] == 0
        workers.scheduler.probe(low)
        original_ready = workers.scheduler.read(identity, low)
        for command, revision in (("revoke", 1), ("activate", 2)):
            workers.work.policy.change(
                identity,
                rfc8785.dumps(
                    {
                        "commandId": str(uuid4()),
                        "kind": "custom_handler",
                        "definitionRef": registration["handlerRef"],
                        "expectedRevision": revision,
                        "command": command,
                    }
                ),
            )
            workers.scheduler.probe(low)
            if command == "revoke":
                assert not workers.scheduler.read(identity, low)["ready"]
                with pytest.raises(ServiceFault, match="definition_unavailable"):
                    workers.prepare(low)
        before = workers.scheduler.read(identity, low)
        assert before["readyAt"] > original_ready["readyAt"]
        assert before["eligibleReadySeconds"] >= original_ready["eligibleReadySeconds"]
    # Restart changes observer identity, preserving stored FIFO and credit.
    with worker_harness(e, settings) as restarted:
        restarted.scheduler.probe(low)
        after = restarted.scheduler.read(identity, low)
        assert after["readyAt"] == before["readyAt"]
        assert after["eligibleReadySeconds"] == before["eligibleReadySeconds"]
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    fixture.docker("stop", "--time", "1", e.container)


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_busy_workers_leave_owner_control_available_and_capacity_reductions_drain(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "slow")
    identifiers = [task(e) for _ in range(3)]
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        # The restarted service can first wait for the end of the old ten-second lease.
        # Each worker runs for 30 s, so the two runs overlap.
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline and client.capacity()["runningUsed"] != 2:
            time.sleep(0.2)
        uri = f"{settings.control_origin}v1/owner/agents/{settings.instance_id}/capacity"
        token = e.requester.fetch_token("peer:task:read")
        proof = create_dpop_proof(e.requester.proof_key, "GET", uri, access_token=token.value)
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=5) as peer:
            denied = peer.get(uri, headers={"Authorization": f"DPoP {token.value}", "DPoP": proof})
        assert denied.status_code in {401, 403}
        before = client.capacity()
        # On a failure, show why each job waits.
        assert before["runningUsed"] == 2, [client.task(item) for item in identifiers]
        assert before["returnReservations"] == 2
        limits(e, runningTaskLimit=1, pendingTaskLimit=1, priorityDefault=3)
        reduced = client.capacity()
        assert reduced["runningLimit"] == 1
        assert (reduced["runningUsed"], reduced["returnReservations"], reduced["pendingUsed"]) == (
            2,
            2,
            1,
        )
        assert (
            sum(
                client.task(identifier)["executionObservation"]["state"] == "running"
                for identifier in identifiers
            )
            == 2
        )
        assert all(client.scheduling(identifier)["basePriority"] == 1 for identifier in identifiers)
        message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=120)
        for retry in range(3):
            try:
                e.client.deliver(message, disclosure_receipt=permission)
                break
            except ServiceFault as error:
                if error.status != 429 or retry == 2:
                    raise
                # Retry only this identical request/unit after ordinary ingress
                # saturation. Reserved owner controls above remain independent.
                time.sleep(1)
        refused = decided(e, UUID(message["payload"]["requestId"]))
        assert refused["decision"] == "declined" and refused["decline"]["code"] == "busy"
        # Owner reads and policy activation above use fresh real DPoP while both
        # capability executors are busy. Wait for trusted exits to drain capacity.
        deadline = time.monotonic() + 80
        while time.monotonic() < deadline:
            capacity = client.capacity()
            if capacity["runningUsed"] == capacity["pendingUsed"] == 0:
                break
            time.sleep(0.5)
        assert client.capacity()["runningUsed"] == 0
        assert client.capacity()["pendingUsed"] == 0
        assert all(
            client.task(identifier)["lifecycle"] == "completed" for identifier in identifiers
        )
    finally:
        client.close()
        fixture.docker("stop", "--time", "1", e.container)
