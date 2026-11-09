"""Run an owner-activated restricted capability through real public services and state."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import threading
import time
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest

from mycelial.launcher import LauncherCatalog
from mycelial.launcher_engine import RootlessEngine
from mycelial.launcher_http import LauncherServer
from mycelial.launcher_jobs import Launcher
from mycelial.policy import definition_reference
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_restricted_workers import certificates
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
from tests.integration.test_workers_postgres import (
    work_environment as work_environment,
)
from tools.identity_fixture import ROOT, write_private
from tools.service_fixture import start_service

pytestmark = [
    pytest.mark.acceptance("A25", "A52", "A62", "A79"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTRICTED_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires real PostgreSQL/Keycloak, rootless launcher and restricted image",
    ),
]


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_owner_activates_restricted_job_and_retrieves_result_after_restart(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    directory = fixture.directory / "launcher"
    directory.mkdir(mode=0o700)
    tls, identities = certificates(directory)
    registration: dict[str, Any] = {
        "handlerRef": {"name": "restricted-echo", "version": "1", "sha256": "0" * 64},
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
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        request, permission = request_with_disclosure(e, accept_seconds=60, complete_seconds=150)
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
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
        for launched in launcher.jobs.values():
            launched.stop()
            if launched.identifier:
                launcher.engine.command("rm", "--force", launched.identifier)
