"""Send received artifacts to a real mTLS launcher that has a stand-in engine."""

from __future__ import annotations

import copy
import hashlib
import http.client
import json
import os
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial import launcher_inputs
from mycelial.launcher import LauncherCatalog
from mycelial.launcher_http import (
    LauncherClient,
    LauncherConnection,
    LauncherServer,
    RestrictedProcess,
)
from mycelial.launcher_jobs import Launcher
from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceFault
from mycelial.trusted_process import StagedInput
from tests.integration.test_restricted_workers import certificates
from tools.identity_fixture import ROOT

pytestmark = pytest.mark.acceptance("A52", "A55", "A79")


class Engine:
    """Run no container: record what a container would have found in its input mount."""

    def __init__(self) -> None:
        """Start with an engine that can stop what it started."""
        self.stops = True
        self.seen: list[dict[str, tuple[int, bytes]]] = []

    def ready(self, handler: Any, directory: Path) -> None:
        """Accept each installed handler."""

    def create(self, handler: Any, name: str, directory: Path, **_: Any) -> str:
        """Copy the names, permissions and bytes at the moment of the launch."""
        self.seen.append(
            {
                str(path.relative_to(directory)): (
                    path.stat().st_mode & 0o777,
                    path.read_bytes() if path.is_file() else b"",
                )
                for path in directory.rglob("*")
                if path.name != ".stage.lock"
            }
        )
        return "c" * 64

    def command(self, *_: str, timeout: float = 10) -> bytes:
        """Accept the start command."""
        return b""

    def attach(self, identifier: str) -> subprocess.Popen[bytes]:
        """Give the relay a process that ends without a result."""
        return subprocess.Popen(  # noqa: S603 - fixed interpreter and code
            [sys.executable, "-I", "-c", "import sys; sys.stdin.buffer.read(4)"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

    def stop(self, identifier: str, *, deadline: float | None = None) -> bool:
        """Report whether the engine observed the end."""
        return self.stops


class Reader:
    """Serve bytes as the guarded artifact reader does."""

    def __init__(self, data: bytes, before: Callable[[], None] = lambda: None) -> None:
        """Call ``before`` ahead of each chunk."""
        self.data, self.before = data, before
        self.closed = False

    def read(self, size: int | None = None) -> bytes:
        """Return at most 64 KiB."""
        self.before()
        chunk, self.data = self.data[:65536], self.data[65536:]
        return chunk

    def close(self) -> None:
        """Record the release of the transfer slot."""
        self.closed = True


def staged(
    data: bytes, *, served: bytes | None = None, before: Callable[[], None] = lambda: None
) -> StagedInput:
    digest = hashlib.sha256(data).hexdigest()
    return StagedInput(
        {"ownerAgentId": str(uuid4()), "artifactId": str(uuid4()), "sha256": digest},
        {"ownerAgentId": str(uuid4()), "artifactId": str(uuid4()), "sha256": digest},
        len(data),
        lambda: Reader(data if served is None else served, before),
    )


@pytest.fixture
def boundary(tmp_path: Path) -> Iterator[Any]:
    context, identities = certificates(tmp_path)
    agents = dict(identities[1:3])
    agent, other = identities[1][1], identities[2][1]
    registration: dict[str, Any] = {
        "handlerRef": {"name": "fixture", "version": "1", "sha256": "0" * 64},
        "role": "capability",
        "imageDigest": "sha256:" + "a" * 64,
        "launchProfileRef": {"name": "restricted-linux-v1", "version": "1", "sha256": "a" * 64},
        "entrypointAlias": "fixture",
        "inputSchema": {"type": "object"},
        "outputSchema": {},
        "capabilityRef": {
            "providerAgentId": agent,
            "name": "fixture",
            "version": "1",
            "sha256": "b" * 64,
        },
    }
    registration["handlerRef"] = definition_reference(registration)
    path = tmp_path / "catalog.json"
    entry = {"registration": registration, "python": "/usr/bin/python", "script": "/fixture.py"}
    path.write_text(json.dumps({"version": 1, "handlers": [entry]}))
    path.chmod(0o600)
    catalog, engine, state = LauncherCatalog(path), Engine(), tmp_path / "state"

    def start() -> Launcher:
        return Launcher(catalog, cast(Any, engine), state)

    launcher = start()
    server = LauncherServer(("127.0.0.1", 0), launcher, context, agents)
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

    def job(*inputs: StagedInput, owner: str = agent, seconds: int = 30) -> dict[str, Any]:
        examples = json.loads((ROOT / "docs/contracts/v1/execution-examples.json").read_text())
        body: dict[str, Any] = copy.deepcopy(examples["valid"][0]["data"])
        until = (datetime.now(UTC) + timedelta(seconds=seconds)).isoformat()
        body.update(
            jobId=str(uuid4()),
            agentId=owner,
            inputRefs=[item.reference for item in inputs],
            state="running",
            completeBy=until.replace("+00:00", "Z"),
            handlerRef=registration["handlerRef"],
            launchProfileRef=registration["launchProfileRef"],
            contractRef=registration["capabilityRef"],
        )
        return body

    try:
        yield SimpleNamespace(
            launcher=launcher,
            engine=engine,
            state=state,
            start=start,
            agent=agent,
            other_agent=other,
            client=client("agent"),
            other=client("other"),
            unregistered=client("unregistered"),
            server=server,
            handler=next(iter(catalog.handlers.values())),
            job=job,
        )
    finally:
        for launched in launcher.jobs.values():
            launched.stop()
        server.shutdown()
        server.server_close()


def stage(client: LauncherClient, job: dict[str, Any], *inputs: StagedInput) -> None:
    client.call(
        "stage",
        {
            "job": job,
            "artifacts": [
                {"artifactRef": item.reference, "sourceRef": item.source, "sizeBytes": item.size}
                for item in inputs
            ],
        },
    )


def leftovers(b: Any) -> list[str]:
    return [
        path.name
        for path in b.state.rglob("*")
        if path.name == "artifacts" or path.name.startswith("upload-")
    ]


def test_launch_puts_each_verified_file_read_only_beside_the_input(boundary: Any) -> None:
    b = boundary
    first, second, empty = staged(b"one" * 60000), staged(b"two"), staged(b"")
    job = b.job(first, second, empty)
    # The large JSON input is staged in the same mount, under its own 16 MiB budget.
    outcome = RestrictedProcess(b.client).run(
        b.handler, job, {"large": "x" * 1200000}, inputs=[first, second, empty]
    )
    assert outcome.worker_instance == "rootless-container:" + "c" * 64
    (seen,) = b.engine.seen
    assert seen["artifacts"][0] == 0o555
    mode, content = seen["artifacts/manifest.json"]
    assert mode == 0o444
    entries = json.loads(content)["artifacts"]
    assert [entry["artifactRef"] for entry in entries] == job["inputRefs"]
    assert [entry["sourceRef"] for entry in entries] == [
        item.source for item in (first, second, empty)
    ]
    for entry, data in zip(entries, (b"one" * 60000, b"two", b""), strict=True):
        assert seen["artifacts/" + entry["file"]] == (0o444, data)
        assert entry["file"] not in {ref["artifactId"] for ref in job["inputRefs"]}
    assert len(seen) == 6
    # The stopped job keeps its evidence, and its staged bytes are gone.
    assert leftovers(b) == []
    assert b.launcher.inputs.reserved == 0
    assert len(list(b.state.glob("*/.stopped"))) == 1


@pytest.mark.parametrize(
    "served,reason",
    [
        (b"other", "artifact_digest_mismatch"),
        (b"shor", "artifact_length_mismatch"),
        (b"longer than declared", "artifact_length_mismatch"),
    ],
)
def test_a_wrong_copy_starts_no_worker_and_leaves_nothing(
    boundary: Any, served: bytes, reason: str
) -> None:
    b, good, bad = boundary, staged(b"good"), staged(b"right", served=served)
    outcome = RestrictedProcess(b.client).run(b.handler, b.job(good, bad), {}, inputs=[good, bad])
    assert (outcome.execution, outcome.reason) == ("not_started", reason)
    assert b.engine.seen == [] and b.launcher.jobs == {}
    assert leftovers(b) == [] and b.launcher.inputs.reserved == 0


def test_the_launcher_itself_checks_the_digest_and_the_length(boundary: Any) -> None:
    b = boundary
    for size, body, reason in (
        (5, b"wrong", "artifact_digest_mismatch"),
        (4, b"wron", "artifact_length_mismatch"),
        (6, b"right!", "artifact_length_mismatch"),
    ):
        item = staged(b"right")
        job = b.job(item)
        stage(b.client, job, item)
        lie = StagedInput(item.reference, item.source, size, partial(Reader, body))
        with pytest.raises(ServiceFault, match=reason):
            b.client.upload(job, 0, lie)
        assert leftovers(b) == [], "one bad upload ends the whole reservation"
        with pytest.raises(ServiceFault, match="job_authority_unavailable"):
            b.client.upload(job, 0, item)


def test_an_upload_is_bound_to_its_certificate_job_generation_and_order(boundary: Any) -> None:
    b = boundary
    item, second = staged(b"right"), staged(b"second")
    job = b.job(item, second)
    with pytest.raises(ServiceFault, match="job_authority_unavailable"):
        b.client.upload(job, 0, item)  # nothing was reserved
    for refused in (b.other, b.unregistered):
        with pytest.raises(ServiceFault, match="job_authority_unavailable"):
            stage(refused, job, item)
    stage(b.client, job, item, second)
    with pytest.raises(ServiceFault, match="job_already_dispatched"):
        stage(b.client, job, item, second)
    for client, changed, index in (
        (b.other, job, 0),
        (b.unregistered, job, 0),
        (b.client, {**job, "generation": job["generation"] + 1}, 0),
        (b.client, {**job, "jobId": str(uuid4())}, 0),
        (b.client, job, 1),
        (b.client, job, 2),
    ):
        with pytest.raises(ServiceFault, match="job_authority_unavailable"):
            client.upload(changed, index, item)
    # The refusals did not damage the correct job.
    b.client.upload(job, 0, item)
    body = {"job": job, "input": {}, "artifacts": 2}
    with pytest.raises(ServiceFault, match="job_authority_unavailable"):
        b.client.call("launch", body)  # the second file is missing
    b.client.upload(job, 1, second)
    later = {**job, "generation": job["generation"] + 1}
    for wrong in (
        {**body, "job": later},
        {**body, "artifacts": 1},
        {**body, "artifacts": 0},
    ):
        with pytest.raises(ServiceFault, match="job_authority_unavailable"):
            b.client.call("launch", wrong)
    with pytest.raises(ServiceFault, match="invalid_request"):
        b.client.call("launch", {"job": job, "input": {}})
    assert b.engine.seen == []
    assert "session" in b.client.call("launch", body)


def test_a_request_cannot_name_a_path_url_or_unlisted_file(boundary: Any) -> None:
    b, item = boundary, staged(b"right")
    job = b.job(item)
    artifact = {"artifactRef": item.reference, "sourceRef": item.source, "sizeBytes": 5}
    unlisted = staged(b"right")
    digestless = {key: value for key, value in item.reference.items() if key != "sha256"}
    for artifacts in (
        [],
        [artifact, artifact],
        [{**artifact, "path": "/etc/passwd"}],
        [{**artifact, "url": "https://example.invalid/"}],
        [{**artifact, "file": "../../escape"}],
        [{**artifact, "sizeBytes": -1}],
        [{**artifact, "sizeBytes": True}],
        [{**artifact, "sizeBytes": 67108865}],
        [{**artifact, "artifactRef": unlisted.reference}],
        [{**artifact, "artifactRef": digestless}],
    ):
        with pytest.raises(ServiceFault) as refused:
            b.client.call("stage", {"job": job, "artifacts": artifacts})
        assert refused.value.status in {400, 403, 413}, artifacts
    for path in (
        f"/v1/upload/../{job['jobId']}/1/0",
        f"/v1/upload/{job['jobId']}/1/0?path=/etc/passwd",
        f"/v1/upload/{job['jobId'].upper()}/1/0",
    ):
        connection = http.client.HTTPSConnection(
            "localhost", b.server.server_port, context=b.client.context
        )
        try:
            headers = {"Content-Type": "application/octet-stream"}
            connection.request("POST", path, b"right", headers)
            assert connection.getresponse().status == 400
        finally:
            connection.close()
    assert leftovers(b) == []


def test_one_agent_cannot_use_the_budget_of_another(
    boundary: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    b, half = boundary, 67108864
    reserved = []
    for _ in range(2):
        item = staged(b"x")
        item = StagedInput(item.reference, item.source, half, item.open)
        reserved.append(b.job(item))
        stage(b.client, reserved[-1], item)
    small = staged(b"x")
    with pytest.raises(ServiceFault, match="busy"):
        stage(b.client, b.job(small), small)
    assert b.launcher.inputs.reserved == 2 * half
    # The other agent has its own budget. Its job names its own certificate's agent.
    foreign = b.job(small, owner=b.other_agent)
    stage(b.other, foreign, small)
    b.other.call("close", {"jobId": foreign["jobId"]})
    b.client.call("close", {"jobId": reserved[0]["jobId"]})
    stage(b.client, b.job(small), small)

    disk = os.statvfs(b.state)
    free = SimpleNamespace(f_bavail=(b.launcher.inputs.reserved + 2**24) // 4096, f_frsize=4096)
    monkeypatch.setattr(os, "statvfs", lambda path: free)
    with pytest.raises(ServiceFault, match="storage_pressure"):
        stage(b.client, b.job(small), small)
    assert disk.f_bavail


def test_an_abandoned_upload_expires_and_a_restart_removes_the_rest(
    boundary: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    b, item = boundary, staged(b"right")
    monkeypatch.setattr(launcher_inputs, "UPLOAD_SECONDS", 0.5)
    expired = b.job(item)
    stage(b.client, expired, item)
    b.client.upload(expired, 0, item)
    deadline = time.monotonic() + 5
    while leftovers(b) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert leftovers(b) == [] and b.launcher.inputs.reserved == 0
    with pytest.raises(ServiceFault, match="job_authority_unavailable"):
        b.client.call("launch", {"job": expired, "input": {}, "artifacts": 1})

    monkeypatch.setattr(launcher_inputs, "UPLOAD_SECONDS", 60)
    abandoned = b.job(item)
    stage(b.client, abandoned, item)
    b.client.upload(abandoned, 0, item)
    assert leftovers(b)
    restarted = b.start()
    # No container ever saw these bytes, so they do not block the new launcher.
    assert leftovers(b) == []
    restarted.ready()
    with pytest.raises(ServiceFault, match="job_authority_unavailable"):
        restarted.launch(b.agent, {"job": abandoned, "input": {}, "artifacts": 1})


def test_bytes_stay_while_a_container_can_still_run(boundary: Any) -> None:
    b, item = boundary, staged(b"right")
    b.engine.stops = False
    job = b.job(item)
    with pytest.raises(ServiceFault, match="launcher_stop_unknown"):
        RestrictedProcess(b.client).run(b.handler, job, {}, inputs=[item])
    assert leftovers(b) == ["artifacts"]
    assert b.launcher.inputs.reserved == 5
    restarted = b.start()
    assert leftovers(b) == ["artifacts"]
    with pytest.raises(ServiceFault, match="launcher_reconciliation_required"):
        restarted.ready()
    # The operator inspects the exact container and records that it stopped.
    (directory,) = (path for path in b.state.iterdir() if not path.name.startswith("probe-"))
    (directory / ".stopped").write_text('{"execution":"failed"}')
    b.start().ready()
    assert leftovers(b) == []


def test_lost_authority_during_an_upload_removes_the_bytes(boundary: Any) -> None:
    b = boundary
    revoked = threading.Event()

    def before() -> None:
        if revoked.is_set():
            raise ServiceFault("task_stop_requested", 403)
        revoked.set()

    def guard() -> None:
        if revoked.is_set():
            raise ServiceFault("task_stop_requested", 403)

    item = staged(b"x" * 200000, before=before)
    outcome = RestrictedProcess(b.client).run(
        b.handler, b.job(item), {}, guard=guard, inputs=[item]
    )
    assert (outcome.execution, outcome.reason) == ("not_started", "task_stop_requested")
    deadline = time.monotonic() + 5
    while leftovers(b) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert leftovers(b) == [] and b.launcher.inputs.reserved == 0


def test_close_during_an_upload_ends_it(boundary: Any) -> None:
    b = boundary
    started, release = threading.Event(), threading.Event()
    calls = 0

    def before() -> None:
        nonlocal calls
        calls += 1
        if calls == 2:
            started.set()
            assert release.wait(5)

    item = staged(b"x" * 200000, before=before)
    job = b.job(item)
    stage(b.client, job, item)
    errors: list[str] = []

    def send() -> None:
        try:
            b.client.upload(job, 0, item)
        except ServiceFault as error:
            errors.append(error.code)

    sender = threading.Thread(target=send)
    sender.start()
    assert started.wait(5)
    assert b.client.call("close", {"jobId": job["jobId"]})["execution"] == "not_started"
    release.set()
    sender.join(timeout=10)
    assert errors and leftovers(b) == [] and b.launcher.inputs.reserved == 0
    with pytest.raises(ServiceFault, match="job_already_dispatched"):
        stage(b.client, job, item)
