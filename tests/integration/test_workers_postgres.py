"""Exercise owner-activated trusted workers through real TLS and PostgreSQL services."""

from __future__ import annotations

import hashlib
import json
import os
import sys
import threading
import time
import traceback
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from sqlalchemy import Connection, text

from mycelial.launcher_http import LauncherClient
from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.services.worker_client import WorkerClient
from mycelial.services.workers import WorkerStore
from tests.integration.record_removal_fixtures import all_records
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    input_with_disclosure,
    request_with_disclosure,
)
from tests.integration.test_work_postgres import (
    allocation_case as _allocation_case,
)
from tests.integration.test_work_postgres import (
    authority_environment as _authority_environment,
)
from tests.integration.test_work_postgres import (
    disclosure_environment as _disclosure_environment,
)
from tests.integration.test_work_postgres import (
    work_environment as _work_environment,
)
from tools.broker_fixture import EffectLedger
from tools.identity_fixture import real_services_host, write_private
from tools.native_host import process_mode
from tools.restore_successor_fixture import close_gate
from tools.service_fixture import start_service

work_environment = _work_environment
allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A01", "A04", "A14", "A25", "A52", "A53", "A62", "A80"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_WORKER_INTEGRATION") != "1" or not real_services_host(),
        reason="requires explicit real trusted-worker qualification",
    ),
]


def install_worker(
    e: WorkEnvironment,
    output_mode: str,
    *,
    source: str | None = None,
    adapters: list[dict[str, str]] | None = None,
    version: str = "1",
) -> tuple[ServiceSettings, dict[str, Any]]:
    fixture = e.disclosure.case[0].fixture
    script = fixture.directory / f"echo-worker-{uuid4().hex}.py"
    expression = {
        "echo": "channel.input",
        "invalid_schema": "42",
        "staged": "{'large': 'x' * 1200000}",
        "slow": "channel.input",
        "malformed": "{}",
    }[output_mode]
    if output_mode == "malformed":
        source = (
            "import sys\nfrom mycelial.worker_channel import JobChannel\n"
            "channel = JobChannel.connect()\n"
            "sys.stdout.buffer.write(channel.stream.encode('result', "
            "{'mode': 'staged', 'artifactId': {}, 'sha256': 'x'}))\n"
            "sys.stdout.buffer.flush()\n"
        )
    write_private(
        script,
        source
        or "from mycelial.worker_channel import JobChannel\nchannel = JobChannel.connect()\n"
        + ("import time\ntime.sleep(30)\n" if output_mode == "slow" else "")
        + "channel.result("
        + expression
        + ")\n",
    )
    reference = {"name": "trusted-python", "version": "1", "sha256": "a" * 64}
    contract = e.contract.publication()
    registration: dict[str, Any] = {
        "handlerRef": {"name": "echo-worker", "version": version, "sha256": "0" * 64},
        "role": "capability",
        "imageDigest": "sha256:" + hashlib.sha256(script.read_bytes()).hexdigest(),
        "launchProfileRef": reference,
        "entrypointAlias": "echo",
        "inputSchema": contract["body"]["inputSchema"],
        "outputSchema": contract["body"]["outputSchema"],
        "capabilityRef": contract["contractRef"],
    }
    registration["handlerRef"] = definition_reference(registration)
    catalog = fixture.directory / f"workers-{uuid4().hex}.json"
    write_private(
        catalog,
        json.dumps(
            {
                "version": 1,
                "handlers": [
                    {
                        "registration": registration,
                        "script": str(script),
                        "adapters": adapters or [],
                    }
                ],
            }
        ),
    )
    e.policies.register("custom_handler", registration, command_id=uuid4())
    settings = e.settings.model_copy(update={"worker_catalog": str(catalog)})
    return settings, registration


@pytest.mark.parametrize("work_environment", [60], indirect=True)
@pytest.mark.parametrize("output_mode", ["echo", "invalid_schema", "staged", "malformed"])
def test_activated_worker_completes_and_owner_result_survives_restart(
    work_environment: WorkEnvironment,
    output_mode: str,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, output_mode)
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
        e.client.deliver(message, disclosure_receipt=permission)
        decision = decided(e, UUID(message["payload"]["requestId"]))
        task_id = UUID(decision["taskRef"]["taskId"])
        task = client.task(task_id)
        input_message, input_permission = input_with_disclosure(e, task)
        e.client.deliver(input_message, disclosure_receipt=input_permission)
        time.sleep(2)
        assert client.task(task_id)["executionObservation"]["state"] == "not_started"
        import httpx2

        from mycelial.identity import create_dpop_proof

        uri = (
            f"{settings.control_origin}v1/owner/agents/{settings.instance_id}"
            f"/tasks/{task_id}/result"
        )
        token = e.requester.fetch_token("peer:task:read")
        proof = create_dpop_proof(e.requester.proof_key, "GET", uri, access_token=token.value)
        with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=5) as unauthorized:
            response = unauthorized.get(
                uri, headers={"Authorization": f"DPoP {token.value}", "DPoP": proof}
            )
        assert response.status_code in {401, 403}
        e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            task = client.task(task_id)
            if task["lifecycle"] != "open":
                break
            time.sleep(0.2)
        if output_mode == "malformed":
            assert task["lifecycle"] == "failed"
            assert client.task(task_id)["executionObservation"]["state"] == "failed"
            with pytest.raises(ServiceFault, match="not_found"):
                client.result(task_id)
            return
        assert task["lifecycle"] == "completed"
        assert task["schemaValidation"]["state"] == (
            "failed" if output_mode == "invalid_schema" else "passed"
        )
        assert task["resultValidation"]["state"] == "unverified"
        expected = {
            "echo": {"message": "hello"},
            "invalid_schema": 42,
            "staged": {"large": "x" * 1200000},
        }[output_mode]
        assert json.loads(client.result(task_id)) == expected
        fixture.docker("stop", "--time", "1", e.container)
        e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        assert client.task(task_id)["lifecycle"] == "completed"
        assert json.loads(client.result(task_id)) == expected
    finally:
        client.close()
        fixture.docker("stop", "--time", "1", e.container)


def run_slow_task(e: WorkEnvironment, client: WorkerClient, *, complete_seconds: int = 150) -> UUID:
    """Give the installed slow worker one task and wait until it runs."""
    message, permission = request_with_disclosure(
        e, accept_seconds=60, complete_seconds=complete_seconds
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    task_id = UUID(decision["taskRef"]["taskId"])
    input_message, input_permission = input_with_disclosure(e, client.task(task_id))
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if client.task(task_id)["executionObservation"]["state"] == "running":
            break
        time.sleep(0.2)
    assert client.task(task_id)["executionObservation"]["state"] == "running"
    return task_id


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_a_closed_class_stops_the_running_worker_of_a_restored_agent(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "slow")
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        task_id = run_slow_task(e, client)
        with e.operator.begin() as connection:
            close_gate(connection)
        stopped = "SELECT job->>'state' FROM control.worker_jobs WHERE task_id=:task"
        deadline = time.monotonic() + 15
        state = "running"
        while state != "stopped" and time.monotonic() < deadline:
            time.sleep(0.2)
            with e.operator.begin() as connection:
                state = connection.execute(text(stopped), {"task": task_id}).scalar_one()
        assert state == "stopped"
        with pytest.raises(ServiceFault, match="not_found"):
            client.result(task_id)
    finally:
        client.close()
        fixture.docker("stop", "--time", "1", e.container)


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_runtime_loss_retains_interrupted_work_without_relaunch(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "slow")
    # Activate before restarting so worker dispatch reads the immutable handler
    # with a cold schema cache. Owner proof consumption must remain available
    # throughout preparation; polling must not hide HTTP 503 with retries.
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        task_id = run_slow_task(e, client)
        fixture.docker("kill", e.container)
        e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        # The killed service still owns a 10-second lease. The new service can only
        # mark the task after that lease ends and its first sweep has run.
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            task = client.task(task_id)
            if task.get("progress") == "recovering":
                break
            time.sleep(0.2)
        assert task["progress"] == "recovering"
        assert task["executionObservation"]["state"] == "unknown"
        with pytest.raises(ServiceFault, match="not_found"):
            client.result(task_id)
    finally:
        client.close()
        fixture.docker("stop", "--time", "1", e.container)


@contextmanager
def worker_harness(
    e: WorkEnvironment,
    settings: ServiceSettings,
    *,
    input_refs: Callable[[Connection, dict[str, Any]], tuple[dict[str, Any], ...]] | None = None,
    artifact_root: Path | None = None,
    staging_root: Path | None = None,
    launcher: LauncherClient | None = None,
) -> Iterator[WorkerStore]:
    from mycelial.services.artifacts import ArtifactStore
    from mycelial.services.authority import AuthorityStore, LiveAuthority
    from mycelial.services.coordinator import DeliveryCoordinator
    from mycelial.services.database import DatabasePools
    from mycelial.services.delivery import DeliveryStore
    from mycelial.services.disclosure_offers import DisclosureInbox
    from mycelial.services.peer_configuration import PeerAuthorityClients
    from mycelial.services.received_artifacts import ReceivedArtifacts
    from mycelial.services.store import ControlStore
    from mycelial.services.work import WorkStore
    from mycelial.services.work_contracts import WorkContracts
    from mycelial.services.worker_catalog import WorkerCatalog
    from mycelial.services.workers import WorkerStore

    fixture = e.disclosure.case[0].fixture
    pools = DatabasePools(settings.database, "agent")
    store = ControlStore(pools, settings)
    peers = PeerAuthorityClients(store)
    authority = LiveAuthority(
        AuthorityStore(store),
        e.network,
        issuer=fixture.issuer,
        principal=UUID(fixture.second_principal_id),
    )
    coordinator = DeliveryCoordinator(DeliveryStore(store), authority=authority)
    work = WorkStore(
        store,
        WorkContracts(settings.instance_id, settings.work_contract_profile),
        DisclosureInbox(store, peers.clients, authority, outgoing_guard=peers.assert_current),
        peers,
        authority,
        fence=coordinator.fence,
        fence_under_storage=coordinator.fence_under_storage,
    )
    received = (
        ReceivedArtifacts(
            ArtifactStore(store, artifact_root), work.disclosures.recipient, work.continuation
        )
        if artifact_root is not None
        else None
    )
    workers = WorkerStore(
        work,
        WorkerCatalog(settings.worker_catalog, restricted=launcher is not None),
        launcher=launcher,
        input_refs=input_refs,
        received=received,
        staging_root=staging_root,
    )
    interrupt = workers.interrupted

    def interrupted(job_id: UUID | None = None) -> None:
        # The product keeps no backend error. Show its place and type in the test log.
        error = sys.exception()
        if error is not None:
            place = traceback.extract_tb(error.__traceback__)[-1]
            print(f"worker interrupted: {error!r} in {place.name}", flush=True)
        interrupt(job_id)

    workers.interrupted = interrupted  # type: ignore[method-assign]
    try:
        deadline = time.monotonic() + 15
        while not coordinator.acquire():
            assert time.monotonic() < deadline
            time.sleep(0.1)
        stopped = threading.Event()

        def renew() -> None:
            while not stopped.wait(2):
                coordinator.renew()

        heartbeat = threading.Thread(target=renew, daemon=True)
        heartbeat.start()
        try:
            yield workers
        finally:
            stopped.set()
            heartbeat.join(timeout=3)
    finally:
        workers.close()
        if received is not None:
            received.artifacts.close()
        work.close()
        peers.close()
        pools.close()


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_session_replacement_and_duplicate_launch_are_fenced(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings, registration = install_worker(e, "echo")
    # Leave the server's executor empty: this explicitly scoped harness owns the
    # same persisted launch boundary and real identities, not mocked permissions.
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    task_id = UUID(decision["taskRef"]["taskId"])
    input_message, input_permission = input_with_disclosure(e, e.client.task(task_id))
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(e, settings) as workers:
        old, _, _, _ = workers.prepare(task_id)
        with pytest.raises(ServiceFault, match="job_already_dispatched"):
            workers.prepare(task_id)
        replacement = workers.replace_session(old)
        with pytest.raises(ServiceFault, match="job_authority_unavailable"):
            workers.guard(old)
        workers.guard(replacement)
        new_runtime = WorkerStore(workers.work, WorkerCatalog(settings.worker_catalog))
        try:
            new_runtime.interrupted()
            with pytest.raises(ServiceFault, match="job_authority_unavailable"):
                workers.guard(replacement)
        finally:
            new_runtime.close()
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    task = e.client.task(task_id)
    assert task["progress"] == "recovering"
    assert task["executionObservation"]["state"] == "unknown"
    fixture.docker("stop", "--time", "1", e.container)


@pytest.fixture
def worker_destination(tmp_path: Path) -> Iterator[EffectLedger]:
    """Keep the synthetic external effect separate from runtime persistence."""
    with EffectLedger(tmp_path) as destination:
        yield destination


# Each case needs its own source database. A source that turns custody on after use has
# older records without a first proof. When one of them expires, it keeps a permanent
# capture gap and correctly refuses all new work.
@pytest.mark.parametrize(
    "authority_environment,work_environment",
    [
        ("worker-action", 60),
        pytest.param(
            "worker-action-captured",
            {"acceptance": 60, "candidates": 3, "outstanding": 1, "capture_root": True},
            marks=pytest.mark.skipif(
                process_mode(), reason="recovery custody needs containers with separate users"
            ),
        ),
    ],
    indirect=True,
)
def test_worker_action_uses_durable_broker_with_current_session(
    work_environment: WorkEnvironment,
    worker_destination: EffectLedger,
) -> None:
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import text

    from mycelial.broker import OperationManifest, OperationRegistry
    from mycelial.broker_http import BrokerHttp
    from mycelial.policy import parse_policy_toml
    from mycelial.services.broker import ProtectedBroker
    from mycelial.services.origins import OriginStore
    from tests.integration.test_recovery_accepted_reconciliation_postgres import (
        assert_task_parent_conflicts_rejected,
        reconcile_root_allocation,
    )
    from tests.integration.test_scheduling_postgres import owner

    e = work_environment
    fixture = e.disclosure.case[0].fixture
    operation = OperationManifest(
        name="worker-ledger",
        version="1",
        origin=worker_destination.origin,
        method="POST",
        path_families=("/effects/",),
        secret_handle="ledger",  # noqa: S106 - public handle; secret stays in the broker.
        input_schema={"type": "object"},
        output_schema={"type": "object"},
        retry_safety="repeat_safe",
        private_addresses=("127.0.0.1", "::1"),
    )
    reference = definition_reference(operation.model_dump(mode="json"))
    parameters = {"message": "hello"}
    parameters_id = uuid4()
    parameters_ref = {
        "ownerAgentId": e.settings.instance_id,
        "artifactId": str(parameters_id),
        "sha256": hashlib.sha256(rfc8785.dumps(parameters)).hexdigest(),
    }
    proposal = {
        "actionKey": "ledger",
        "adapterRef": reference,
        "path": "/effects/add",
        "parameters": parameters,
        "parametersRef": parameters_ref,
    }
    source = "from mycelial.worker_channel import JobChannel\nchannel = JobChannel.connect()\n"
    source += "channel.result(channel.action(" + repr(proposal) + "))\n"
    settings, registration = install_worker(e, "echo", source=source, adapters=[reference])
    policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
    policy.update(
        ownerId=settings.owner_id, agentId=settings.instance_id, name="worker-action-" + uuid4().hex
    )
    policy["rules"] = [
        {
            "ruleId": "accept-and-act",
            "operations": ["work.accept", "action.execute"],
            "when": {"fact": "/contract/name", "op": "eq", "valueType": "string", "value": "echo"},
            "effect": "allow",
            "reasonCode": "owner_policy",
        }
    ]
    previous = next(
        item
        for item in e.policies.activations()["items"]
        if item["kind"] == "policy" and item["state"] == "active"
    )
    e.policies.register("policy", policy, command_id=uuid4())
    e.policies.change(
        "policy", definition_reference(policy), previous["revision"], command_id=uuid4()
    )
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    message, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]), seconds=40)
    assert decision["decision"] == "accepted", decision
    task_id = UUID(decision["taskRef"]["taskId"])
    allocation = UUID(message["payload"]["requestUnitRef"]["allocationId"])
    if e.recovery_journal is not None:
        assert "error" not in reconcile_root_allocation(e, allocation)
    input_message, input_permission = input_with_disclosure(e, e.client.task(task_id))
    e.client.deliver(input_message, disclosure_receipt=input_permission)
    fixture.docker("stop", "--time", "1", e.container)
    with worker_harness(
        e, settings, input_refs=lambda connection, task: (parameters_ref,)
    ) as workers:
        identity = owner(e)
        with e.operator.begin() as connection:
            connection.execute(
                text(
                    "UPDATE control.principals SET scopes=array_append(scopes,"
                    "'owner:artifact:manage') WHERE principal_id=:id"
                ),
                {"id": identity.principal_id},
            )
        origins = OriginStore(workers.store)
        origins.register_task_derivation(
            identity,
            task_id,
            parameters_id,
            rfc8785.dumps(parameters),
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(minutes=10),
            allow_minimal_control=True,
        )

        def retain_result(
            data: bytes, sources: tuple[dict[str, Any], ...], until: datetime
        ) -> dict[str, Any]:
            content = origins.register_derived(
                identity,
                uuid4(),
                data,
                sources=tuple(UUID(ref["artifactId"]) for ref in sources),
                classification="internal",
                delete_by=until,
                content_class="result",
                allow_minimal_control=True,
            )
            return {
                "ownerAgentId": settings.instance_id,
                "artifactId": str(content.artifact_id),
                "sha256": hashlib.sha256(data).hexdigest(),
            }

        workers.broker.http.close()
        workers.broker = ProtectedBroker(
            workers.store,
            OperationRegistry((operation,)),
            BrokerHttp(tls=worker_destination.tls),
            secret_resolver=lambda handle: "synthetic-secret" if handle == "ledger" else None,
            authority=workers.work.authority,
            context_authority=workers.context,
            worker_sessions=True,
            retain_result=retain_result,
        )
        workers.execute(task_id)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        assert client.task(task_id)["lifecycle"] == "completed"
        output = json.loads(client.result(task_id))
        assert output["receipt"]["outcome"] == "succeeded"
        assert output["result"] == {"applied": True}
        assert worker_destination.effects == [parameters]
        finished = client.task(task_id)
        cancelled = client.cancel(task_id, finished["revision"], command_id=uuid4())
        assert cancelled["lifecycle"] == "completed"
        assert cancelled["cancellation"]["state"] == "none"
        assert cancelled["externalEffectState"] == "unknown"
        assert worker_destination.effects == [parameters]
        assert "synthetic-secret" not in json.dumps(output)
        if e.recovery_journal is not None:
            from mycelial.services.recovery import ExecutionRecovery
            from mycelial.services.work import timestamp
            from tools.recovery_journal_records_fixture import read_restore_prefix

            base, goals, root_owner, _, _, goal = e.disclosure.case
            uncertain = reconcile_root_allocation(e, allocation)
            assert "error" not in uncertain, uncertain
            with base.operator.begin() as connection:
                flags = connection.execute(
                    text(
                        "SELECT reservation_held,continuation_open "
                        "FROM control.request_allocations WHERE allocation_id=:id"
                    ),
                    {"id": allocation},
                ).one()
            assert tuple(flags) == (True, False)
            assert_task_parent_conflicts_rejected(e, uncertain["allocation"])
            with pytest.raises(ServiceFault):
                request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
            assert reconcile_root_allocation(e, allocation) == uncertain
            # Only an independently queried, installed adapter observation can
            # establish the effect; the original HTTP success remains unknown.
            fixture.docker("stop", "--time", "1", e.container)
            with worker_harness(e, settings) as workers:
                workers.broker.http.close()
                workers.broker = ProtectedBroker(
                    workers.store,
                    OperationRegistry((operation,)),
                    BrokerHttp(tls=worker_destination.tls),
                    secret_resolver=lambda handle: (
                        "synthetic-secret" if handle == "ledger" else None
                    ),
                    authority=workers.work.authority,
                    context_authority=workers.context,
                    worker_sessions=True,
                )
                assert worker_destination.effects == [parameters]
                receipt = {
                    **output["receipt"],
                    "receiptId": str(uuid4()),
                    "effectState": "confirmed_applied",
                    "observedAt": timestamp(datetime.now(UTC)),
                    "evidenceRefs": [
                        {"ownerAgentId": settings.instance_id, "artifactId": str(uuid4())}
                    ],
                }
                ExecutionRecovery(workers, compatibility_only=True).reconcile_action(
                    UUID(receipt["actionId"]),
                    reference,
                    output["intent"]["parametersSha256"],
                    receipt,
                )
            e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
            known = client.task(task_id)
            assert known["revision"] == finished["revision"]
            assert known["externalEffectState"] == "confirmed_applied"
            settled = reconcile_root_allocation(e, allocation)
            assert "error" not in settled, settled
            assert settled["allocation"]["revision"] == uncertain["allocation"]["revision"] + 1
            with base.operator.begin() as connection:
                flags = connection.execute(
                    text(
                        "SELECT reservation_held,continuation_open "
                        "FROM control.request_allocations WHERE allocation_id=:id"
                    ),
                    {"id": allocation},
                ).one()
            assert tuple(flags) == (False, False)
            assert worker_destination.effects == [parameters]
            journal = e.recovery_journal
            journal.restart_custodian()
            assert reconcile_root_allocation(e, allocation) == settled
            records = all_records(journal)
            transitions = [
                item
                for item in records
                if item["record"]["phase"] == "commit"
                and item["record"]["data"].get("kind") == "allocation_task_reconciled"
            ]
            assert len(transitions) == 2
            assert (
                transitions[1]["record"]["data"]["previousRecordHash"]
                == transitions[0]["recordHash"]
            )
            # The service still runs. It can remove an expired record between the two reads,
            # which adds records after these.
            assert read_restore_prefix(journal)["records"][: len(records)] == records
            second, _ = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
            assert second["payload"]["requestUnitRef"]["allocationId"] != str(allocation)
            assert (
                goals.read(root_owner, UUID(goal["goalRef"]["goalId"]))["workBudget"][
                    "requestsUsed"
                ]
                == 2
            )
    finally:
        client.close()
        fixture.docker("stop", "--time", "1", e.container)
