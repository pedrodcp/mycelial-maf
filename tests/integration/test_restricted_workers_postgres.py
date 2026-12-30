"""Run an owner-activated restricted capability through real public services and state."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from mycelial.launcher import LauncherCatalog
from mycelial.launcher_engine import RootlessEngine
from mycelial.launcher_http import LauncherClient, LauncherConnection, LauncherServer
from mycelial.launcher_jobs import Launcher
from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceSettings
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_restricted_workers import certificates
from tests.integration.test_scheduling_postgres import owner
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    input_with_disclosure,
    request_with_disclosure,
)
from tests.integration.test_worker_artifact_input_postgres import artifact_task, receive_input
from tests.integration.test_workers_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_workers_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_workers_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_workers_postgres import (
    work_environment as work_environment,
)
from tests.integration.test_workers_postgres import worker_harness
from tools.identity_fixture import ROOT, write_private
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A25", "A52", "A62", "A79"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTRICTED_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires real PostgreSQL/Keycloak, rootless launcher and restricted image",
    ),
]


@contextmanager
def restricted(e: WorkEnvironment) -> Iterator[tuple[ServiceSettings, dict[str, Any], Launcher]]:
    """Run one real launcher for this agent and register its installed handler."""
    fixture = e.disclosure.case[0].fixture
    # Several cases can share one fixture directory and one agent.
    number = uuid4().int % 1000000 + 1
    directory = fixture.directory / f"launcher-{number}"
    directory.mkdir(mode=0o700)
    tls, identities = certificates(directory)
    registration: dict[str, Any] = {
        "handlerRef": {"name": "restricted-echo", "version": str(number), "sha256": "0" * 64},
        "role": "capability",
        "imageDigest": os.environ["MYCELIAL_LAUNCHER_IMAGE"],
        "launchProfileRef": {"name": "restricted-linux-v1", "version": "1", "sha256": "a" * 64},
        "entrypointAlias": "echo",
        "inputSchema": e.contract.publication()["body"]["inputSchema"],
        "outputSchema": e.contract.publication()["body"]["outputSchema"],
        "capabilityRef": e.contract.publication()["contractRef"],
    }
    registration["handlerRef"] = definition_reference(registration)
    catalog = directory / "catalog.json"
    write_private(
        catalog,
        json.dumps(
            {
                "version": 1,
                "handlers": [
                    {
                        "registration": registration,
                        "python": "/usr/local/bin/python",
                        "script": "/fixture.py",
                    }
                ],
            }
        ),
    )
    launcher = Launcher(
        LauncherCatalog(catalog),
        RootlessEngine(
            Path(os.environ["MYCELIAL_ROOTLESS_SOCKET"]),
            ROOT / "deploy/seccomp-service.json",
            hashlib.sha256((ROOT / "deploy/seccomp-service.json").read_bytes()).hexdigest(),
        ),
        directory / "state",
    )
    server = LauncherServer(
        ("127.0.0.1", 0), launcher, tls, {identities[1][0]: e.settings.instance_id}
    )
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = directory / "connection.json"
    write_private(
        connection,
        json.dumps(
            {
                "origin": f"https://localhost:{server.server_port}/",
                "ca_file": str(directory / "ca.crt"),
                "certificate": str(directory / "agent.crt"),
                "private_key": str(directory / "agent.key"),
            }
        ),
    )
    worker_catalog = directory / "workers.json"
    write_private(
        worker_catalog,
        json.dumps({"version": 1, "handlers": [{"registration": registration, "adapters": []}]}),
    )
    e.policies.register("custom_handler", registration, command_id=uuid4())
    settings = e.settings.model_copy(
        update={
            "profile": "restricted_linux",
            "worker_catalog": str(worker_catalog),
            "launcher_connection": str(connection),
        }
    )
    try:
        yield settings, registration, launcher
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
        for launched in launcher.jobs.values():
            launched.stop()
            if launched.identifier:
                launcher.engine.command("rm", "--force", launched.identifier)


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_owner_activates_restricted_job_and_retrieves_result_after_restart(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    with restricted(e) as (settings, registration, _):
        fixture.docker("stop", "--time", "1", e.container)
        e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        client = WorkerClient(
            settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
        )
        try:
            request, permission = request_with_disclosure(
                e, accept_seconds=60, complete_seconds=150
            )
            e.client.deliver(request, disclosure_receipt=permission)
            decision = decided(e, UUID(request["payload"]["requestId"]))
            task_id = UUID(decision["taskRef"]["taskId"])
            message, permission = input_with_disclosure(e, client.task(task_id))
            e.client.deliver(message, disclosure_receipt=permission)
            time.sleep(1)
            assert client.task(task_id)["executionObservation"]["state"] == "not_started"
            e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
            deadline = time.monotonic() + 25
            while time.monotonic() < deadline:
                observed = client.task(task_id)
                if observed["lifecycle"] != "open":
                    break
                time.sleep(0.2)
            assert observed["lifecycle"] == "completed"
            assert observed["schemaValidation"]["state"] == "passed"
            assert observed["resultValidation"]["state"] == "unverified"
            assert json.loads(client.result(task_id)) == {"message": "hello"}
            fixture.docker("stop", "--time", "1", e.container)
            e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
            assert json.loads(client.result(task_id)) == {"message": "hello"}
        finally:
            client.close()
            fixture.docker("stop", "--time", "1", e.container)


@pytest.mark.parametrize(
    "work_environment", [{"acceptance": 60, "candidates": 3, "artifact_input": True}], indirect=True
)
@pytest.mark.parametrize("fault", [None, "changed_copy"])
def test_received_file_reaches_a_restricted_worker(
    work_environment: WorkEnvironment, tmp_path: Path, fault: str | None
) -> None:
    e = work_environment
    data = b"independently disclosed worker input\n"
    with restricted(e) as (settings, registration, launcher):
        e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
        task, source, offer = artifact_task(e, data)
        identifier = UUID(task["taskRef"]["taskId"])
        e.disclosure.case[0].fixture.docker("stop", "--time", "1", e.container)
        volume, staging = tmp_path / "received", tmp_path / "staging"
        volume.mkdir(mode=0o700)
        staging.mkdir(mode=0o700)
        connection = LauncherConnection.model_validate_json(
            Path(str(settings.launcher_connection)).read_text()
        )
        with worker_harness(
            e,
            settings,
            artifact_root=volume,
            staging_root=staging,
            launcher=LauncherClient(connection),
        ) as workers:
            receive_input(workers, source, offer, max_bytes=65536)
            prepared = workers.prepare(identifier)
            if fault is not None:
                (stored,) = (path for path in volume.rglob("*") if path.is_file())
                stored.chmod(0o600)
                stored.write_bytes(data.upper())
            workers.run_prepared(*prepared)
            view = workers.owner_read(owner(e), identifier)
            if fault is None:
                assert view["lifecycle"] == "completed", view
                assert json.loads(workers.owner_read(owner(e), identifier, result=True)) == {
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "size": len(data),
                }
            else:
                assert view["executionObservation"]["state"] == "not_started", view
                assert view["outcomeReason"] == "artifact_digest_mismatch"
                assert launcher.jobs == {}
            assert launcher.inputs.reserved == 0
            assert not list(launcher.directory.glob("*/artifacts"))
            assert not list(launcher.directory.glob("upload-*"))
            capacity = workers.scheduler.read(owner(e))
            assert capacity["runningUsed"] == 0 and capacity["returnReservations"] == 0
