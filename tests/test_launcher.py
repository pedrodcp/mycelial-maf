"""Exercise the operator catalog boundary independently of a Docker installation."""

import hashlib
import json
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.launcher import LauncherCatalog
from mycelial.launcher_http import LauncherClient, LauncherConnection, LauncherServer
from mycelial.launcher_jobs import Launcher
from mycelial.services.settings import ServiceFault
from tests.integration.test_restricted_workers import certificates


@pytest.mark.acceptance("A52", "A79")
def test_catalog_rejects_arbitrary_launch_options(tmp_path: Path) -> None:
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps({"version": 1, "handlers": [{"command": "sh", "mounts": ["/"]}]}))
    path.chmod(0o600)
    with pytest.raises(ServiceFault, match="invalid_launcher_catalog"):
        LauncherCatalog(path)


@pytest.mark.acceptance("A52", "A82")
def test_an_observer_reads_job_states_and_changes_nothing(tmp_path: Path) -> None:
    context, identities = certificates(tmp_path)
    agent, foreign = identities[1][1], identities[2][1]
    launcher = Launcher(
        cast(Any, SimpleNamespace(handlers={})), cast(Any, None), tmp_path / "state"
    )
    with pytest.raises(ServiceFault, match="invalid_launcher_configuration"):
        LauncherServer(
            ("127.0.0.1", 0), launcher, context, dict(identities[1:2]), dict(identities[1:2])
        )
    server = LauncherServer(
        ("127.0.0.1", 0), launcher, context, dict(identities[1:2]), {identities[2][0]: agent}
    )
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def client(alias: str) -> LauncherClient:
        return LauncherClient(
            LauncherConnection(
                origin=f"https://localhost:{server.server_port}/",
                ca_file=str(tmp_path / "ca.crt"),
                certificate=str(tmp_path / f"{alias}.crt"),
                private_key=str(tmp_path / f"{alias}.key"),
            )
        )

    owner, observer = client("agent"), client("other")

    def directory(job: str, owned_by: str = agent) -> Path:
        path = launcher.directory / hashlib.sha256((owned_by + job).encode()).hexdigest()
        path.mkdir(mode=0o700)
        return path

    try:
        never, stopped, cut, interrupted, hidden, absent, running = (str(uuid4()) for _ in range(7))
        assert owner.call("close", {"jobId": never})["execution"] == "not_started"
        evidence = {"execution": "failed", "reason": None, "worker_instance": "rootless:1"}
        (directory(stopped) / ".stopped").write_text(json.dumps(evidence))
        (directory(cut) / ".stopped").write_text(json.dumps(evidence)[:-4])
        directory(interrupted)
        (directory(hidden, foreign) / ".stopped").write_text(json.dumps(evidence))
        launcher.jobs["token"] = cast(
            Any,
            SimpleNamespace(job={"agentId": agent, "jobId": running}, finished=threading.Event()),
        )
        before = sorted(launcher.directory.rglob("*"))
        assert {
            job: observer.call("observe", {"jobId": job})["observation"]
            for job in (never, stopped, cut, interrupted, hidden, absent, running)
        } == {
            never: "never_started",
            stopped: "stopped",
            cut: "unknown",
            interrupted: "unknown",
            # Another agent's job looks like a job that does not exist.
            hidden: "absent",
            absent: "absent",
            running: "running",
        }
        assert sorted(launcher.directory.rglob("*")) == before
        for operation in ("close", "launch", "ready", "stop"):
            with pytest.raises(ServiceFault, match="job_authority_unavailable"):
                observer.call(operation, {"jobId": absent})
        for refused in (owner, client("unregistered")):
            with pytest.raises(ServiceFault, match="job_authority_unavailable"):
                refused.call("observe", {"jobId": absent})
        with pytest.raises(ServiceFault, match="invalid_request"):
            observer.call("observe", {"jobId": "../state"})
    finally:
        server.shutdown()
        server.server_close()
