"""Attack the restricted worker boundary with a real rootless Linux engine."""

from __future__ import annotations

import os
import platform
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from mycelial.launcher_engine import RootlessEngine
from mycelial.launcher_http import RestrictedProcess
from mycelial.launcher_jobs import Launcher
from mycelial.services.settings import ServiceFault
from mycelial.trusted_process import StagedInput
from tests.integration.test_restricted_workers import environment, job
from tests.test_launcher_inputs import stage, staged
from tools.identity_fixture import ROOT

__all__ = ["environment"]
pytestmark = [
    pytest.mark.acceptance("A52", "A79"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTRICTED_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real rootless-engine/mTLS qualification",
    ),
]


def attack(e: dict[str, Any], value: dict[str, Any], *, seconds: int = 60) -> Any:
    outcome = RestrictedProcess(e["client"]).run(e["handler"], job(e, seconds=seconds), value)
    assert outcome.execution == "completed", outcome
    return outcome.output


def launched(e: dict[str, Any], specification: dict[str, Any]) -> Any:
    """Find the launcher's own record of one job."""
    return next(
        item
        for item in list(e["launcher"].jobs.values())
        if item.job["jobId"] == specification["jobId"]
    )


def test_a_worker_cannot_use_privileges_or_change_the_host(environment: dict[str, Any]) -> None:
    result = attack(environment, {"mode": "attack", "attack": "privileges"})
    assert set(result["calls"].values()) == {"EPERM"}, result["calls"]
    assert "ALLOWED" not in result["written"].values(), result["written"]
    # The cgroup files exist in the worker, so a refusal there is about the limit itself.
    assert result["written"]["/sys/fs/cgroup/memory.max"] in {"EACCES", "EROFS", "EPERM"}
    assert result["devices"] == []


def test_a_worker_reaches_no_metadata_name_server_engine_or_other_job(
    environment: dict[str, Any],
) -> None:
    e = environment
    other = e["client"].call("launch", {"job": job(e, seconds=60), "input": {"mode": "slow"}})
    try:
        result = attack(
            e,
            {
                "mode": "surroundings",
                # The launcher itself listens on the host's loopback address.
                "local_ports": [e["server"].server_port],
                "sockets": [os.environ["MYCELIAL_ROOTLESS_SOCKET"]],
            },
        )
    finally:
        e["client"].call("stop", other)
    assert result == {
        "reached": [],
        "names": [],
        "unix": 0,
        "processes": [],
        "engines": [],
        "input": [],
        "environment": [],
    }


@pytest.mark.parametrize(
    "name,check",
    [
        (
            "memory",
            lambda r: r["signal"] == 9 and r["kills"] >= 1 and r["peak"] <= 268435456,
        ),
        ("processes", lambda r: r["refused"] == "EAGAIN" and 32 <= r["created"] < 64),
        (
            "disk",
            lambda r: (
                r["/tmp"] == [67108864, "ENOSPC"]  # noqa: S108 - the bounded worker filesystem
                and r["/output"][1] == "ENOSPC"
                and r["/output"][0] <= 16777216
                and r["file"] == "EFBIG"
                and r["file_bytes"] == 16777216
            ),
        ),
        ("cpu", lambda r: r["cores"] <= 1.15 and r["throttled"] > 0),
        ("descriptors", lambda r: r["refused"] == "EMFILE" and r["opened"] <= 128),
    ],
)
def test_the_kernel_stops_each_kind_of_exhaustion_at_its_limit(
    environment: dict[str, Any], name: str, check: Callable[[dict[str, Any]], bool]
) -> None:
    result = attack(environment, {"mode": "attack", "attack": name})
    assert check(result), result


def test_a_worker_that_exhausts_its_own_memory_fails_and_leaves_no_container(
    environment: dict[str, Any],
) -> None:
    e, specification = environment, job(environment, seconds=60)
    outcome = RestrictedProcess(e["client"]).run(
        e["handler"], specification, {"mode": "exhaust_own_memory"}
    )
    assert outcome.execution == "failed" and outcome.output is None
    assert outcome.worker_instance is not None
    state = e["engine"].inspect(launched(e, specification).identifier)["State"]
    assert not state["Running"] and state["OOMKilled"]


def test_control_stays_available_while_workers_exhaust_everything(
    environment: dict[str, Any],
) -> None:
    """Two hostile workers use every resource and refuse to stop."""
    e = environment
    hostile = [job(e, seconds=120) for _ in range(2)]
    sessions = [
        e["client"].call("launch", {"job": specification, "input": {"mode": "exhaust_everything"}})
        for specification in hostile
    ]
    try:
        records = [launched(e, specification) for specification in hostile]
        deadline = time.monotonic() + 40
        while any(
            len((e["engine"].command("top", r.identifier)).splitlines()) < 40 for r in records
        ):
            assert time.monotonic() < deadline, "the attack did not start"
            time.sleep(0.5)
        # A full readiness probe starts new containers, and an ordinary job completes.
        e["launcher"].verified_at = 0.0
        e["client"].ready()
        assert attack(e, {"mode": "echo", "value": {"answer": 42}}) == {"answer": 42}
        assert all(e["client"].call("poll", session) == {"waiting": True} for session in sessions)
    finally:
        stopped = []
        for session in sessions:
            started = time.monotonic()
            outcome = e["client"].call("stop", session)
            stopped.append((outcome, time.monotonic() - started))
    for (outcome, elapsed), record in zip(stopped, records, strict=True):
        assert outcome["worker_instance"] == "rootless-container:" + record.identifier
        assert elapsed < 12
        assert not e["engine"].inspect(record.identifier)["State"]["Running"]


def test_deadline_stops_a_worker_that_refuses_to_stop(environment: dict[str, Any]) -> None:
    e, specification = environment, job(environment, seconds=8)
    outcome = RestrictedProcess(e["client"]).run(
        e["handler"], specification, {"mode": "exhaust_everything"}
    )
    assert outcome.execution == "failed" and outcome.reason == "deadline_elapsed", outcome
    assert not e["engine"].inspect(launched(e, specification).identifier)["State"]["Running"]


@pytest.mark.parametrize("mode", ["launch_frame", "duplicate_key_frame", "partial_frame"])
def test_a_worker_cannot_ask_the_launcher_for_another_program(
    environment: dict[str, Any], mode: str
) -> None:
    calls: list[Any] = []
    before = set(environment["launcher"].jobs)
    outcome = RestrictedProcess(environment["client"]).run(
        environment["handler"],
        job(environment, seconds=8),
        {"mode": mode},
        action=lambda value: calls.append(value),
    )
    assert outcome.execution == "failed" and outcome.output is None
    assert calls == []
    assert len(set(environment["launcher"].jobs) - before) == 1


def with_inputs(e: dict[str, Any], *inputs: StagedInput, seconds: int = 60) -> dict[str, Any]:
    return {**job(e, seconds=seconds), "inputRefs": [item.reference for item in inputs]}


def test_a_worker_reads_its_files_and_cannot_change_or_escape_them(
    environment: dict[str, Any],
) -> None:
    e = environment
    # 64 MiB is the whole budget of one job and four times the worker's JSON input.
    large, small = staged(b"0123456789abcdef" * 4194303), staged(b"small")
    specification = with_inputs(e, large, small)
    outcome = RestrictedProcess(e["client"]).run(
        e["handler"],
        specification,
        {
            "mode": "staged_input",
            "artifactRefs": [large.source, small.reference],
            "padding": "x" * 1200000,
        },
        inputs=[large, small],
    )
    assert outcome.execution == "completed", outcome
    result = outcome.output
    assert result["contents"] == [[item.size, item.reference["sha256"]] for item in (large, small)]
    assert result["files"] == 3 and result["unchanged"] and result["above_is_root"]
    assert "ALLOWED" not in result["outcomes"].values(), result["outcomes"]
    assert set(result["refused"].values()) == {"artifact_input_unavailable"}, result["refused"]

    record = launched(e, specification)
    mounts = e["engine"].inspect(record.identifier)["Mounts"]
    assert [(mount["Destination"], mount["RW"]) for mount in mounts] == [("/input", False)]
    assert not (record.directory / "artifacts").exists()
    assert (record.directory / ".stopped").is_file()
    assert e["launcher"].inputs.reserved == 0


def test_a_worker_cannot_see_the_files_of_another_job(environment: dict[str, Any]) -> None:
    e, item = environment, staged(b"private to the other job")
    other = with_inputs(e, item)
    stage(e["client"], other, item)
    e["client"].upload(other, 0, item)
    session = e["client"].call("launch", {"job": other, "input": {"mode": "slow"}, "artifacts": 1})
    directory = launched(e, other).directory
    try:
        result = attack(e, {"mode": "surroundings", "sockets": [str(directory / "artifacts")]})
        assert result["input"] == [] and result["engines"] == []
        # Without a staged file, a reference is only a name.
        named = with_inputs(e, item)
        outcome = RestrictedProcess(e["client"]).run(
            e["handler"], named, {"artifactRef": item.reference}
        )
        assert outcome.execution == "failed" and outcome.output is None
        assert (directory / "artifacts").is_dir()
    finally:
        e["client"].call("stop", session)
    assert not (directory / "artifacts").exists()


@pytest.mark.parametrize("ending", ["deadline", "refuses_to_stop", "memory"])
def test_files_are_removed_after_each_bad_ending(environment: dict[str, Any], ending: str) -> None:
    e, item = environment, staged(b"private")
    specification = with_inputs(e, item, seconds=60 if ending == "memory" else 8)
    mode = {
        "deadline": "slow",
        "refuses_to_stop": "exhaust_everything",
        "memory": "exhaust_own_memory",
    }[ending]
    outcome = RestrictedProcess(e["client"]).run(
        e["handler"], specification, {"mode": mode}, inputs=[item]
    )
    assert outcome.execution == "failed" and outcome.worker_instance is not None
    assert not (launched(e, specification).directory / "artifacts").exists()
    assert e["launcher"].inputs.reserved == 0


def test_a_restart_keeps_the_files_of_a_running_worker_until_it_is_reconciled(
    environment: dict[str, Any],
) -> None:
    e, item = environment, staged(b"private")
    state = e["directory"] / uuid4().hex
    first = Launcher(e["catalog"], e["engine"], state)
    running, abandoned = with_inputs(e, item), with_inputs(e, item)
    identifier = None
    for specification in (running, abandoned):
        first.stage(
            e["agent"],
            {
                "job": specification,
                "artifacts": [
                    {
                        "artifactRef": item.reference,
                        "sourceRef": item.source,
                        "sizeBytes": item.size,
                    }
                ],
            },
        )
        first.upload(
            e["agent"],
            specification["jobId"],
            specification["generation"],
            0,
            item.size,
            item.open().read,
        )
    token = first.launch(e["agent"], {"job": running, "input": {"mode": "slow"}, "artifacts": 1})[
        "session"
    ]
    record = first.session(e["agent"], token)
    identifier = record.identifier
    try:
        deadline = time.monotonic() + 20
        while record.process is None:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        # A new launcher finds one running container and one upload without a container.
        restarted = Launcher(e["catalog"], e["engine"], state)
        assert (record.directory / "artifacts").is_dir()
        assert not list(state.glob("upload-*"))
        with pytest.raises(ServiceFault, match="reconciliation"):
            restarted.ready()
        assert e["engine"].inspect(identifier)["State"]["Running"]
    finally:
        record.stop()
        e["engine"].command("rm", "--force", identifier)
    assert not (record.directory / "artifacts").exists()
    Launcher(e["catalog"], e["engine"], state).ready()


INJECTED: dict[str, Any] = {
    "image": "attacker/image:latest",
    "imageDigest": "sha256:" + "f" * 64,
    "command": ["sh", "-c", "id"],
    "entrypoint": "/bin/sh",
    "script": "/tmp/attacker.py",  # noqa: S108 - an injected value that is never opened
    "privileged": True,
    "mounts": ["/:/host"],
    "seccomp": "unconfined",
}


def test_input_cannot_choose_the_command_image_or_profile(environment: dict[str, Any]) -> None:
    """The same names are refused beside a job, and are only data inside its input."""
    e = environment
    for name, value in INJECTED.items():
        for place in ("body", "job"):
            body: dict[str, Any] = {"job": job(e), "input": {}}
            (body if place == "body" else body["job"])[name] = value
            with pytest.raises(ServiceFault):
                e["client"].call("launch", body)
    escaped = job(e)
    escaped["jobId"] = "../../" + str(uuid4())
    with pytest.raises(ServiceFault):
        e["client"].call("launch", {"job": escaped, "input": {}})

    plain, injected = job(e), job(e)
    process = RestrictedProcess(e["client"])
    process.run(e["handler"], plain, {"mode": "echo", "value": {}})
    outcome = process.run(e["handler"], injected, {"mode": "echo", "value": INJECTED, **INJECTED})
    assert outcome.output == INJECTED

    def shape(specification: dict[str, Any]) -> dict[str, Any]:
        record = e["engine"].inspect(launched(e, specification).identifier)
        host = {key: value for key, value in record["HostConfig"].items() if key != "Mounts"}
        return {
            "image": record["Image"],
            "path": record["Path"],
            "arguments": record["Args"],
            "environment": record["Config"]["Env"],
            "mounts": [mount["Destination"] for mount in record["Mounts"]],
            "host": host,
        }

    assert shape(injected) == shape(plain)


class IgnoredLimit(RootlessEngine):
    """Create the probe without one restriction, as an engine that ignores it would do."""

    def __init__(self, change: Callable[[list[str]], list[str]] | None) -> None:
        """Keep the real engine and its real kernel; change only the requested options."""
        import hashlib

        seccomp = ROOT / "deploy/seccomp-service.json"
        super().__init__(
            Path(os.environ["MYCELIAL_ROOTLESS_SOCKET"]),
            seccomp,
            hashlib.sha256(seccomp.read_bytes()).hexdigest(),
        )
        self.change = change
        self.started = 0

    def command(self, *arguments: str, timeout: float = 10) -> bytes:
        """Change one ``create`` command; count probes that really started."""
        selected = list(arguments)
        if selected[0] == "create" and self.change is not None:
            changed = self.change(selected)
            assert changed != selected, "the restriction was not in the command"
            selected = changed
        self.started += selected[0] == "start"
        return super().command(*selected, timeout=timeout)

    def verify(self, identifier: str, *, timeout: float = 10) -> None:
        """Trust the engine's report, so that only the probe inside can find the problem."""


def without(*prefixes: str) -> Callable[[list[str]], list[str]]:
    return lambda values: [value for value in values if not value.startswith(prefixes)]


def replaced(old: str, new: str) -> Callable[[list[str]], list[str]]:
    return lambda values: [new if value.startswith(old) else value for value in values]


RESTRICTIONS: dict[str, Callable[[list[str]], list[str]]] = {
    "memory": without("--memory"),
    "larger memory": lambda values: [
        value.replace("268435456", "536870912") if value.startswith("--memory") else value
        for value in values
    ],
    "swap": replaced("--memory-swap", "--memory-swap=536870912"),
    "processes": without("--pids-limit"),
    "processor": without("--cpus"),
    "two processors": replaced("--cpus", "--cpus=2"),
    "network": replaced("--network", "--network=bridge"),
    "read-only image": without("--read-only"),
    "user": replaced("--user", "--user=0:0"),
    "capabilities": without("--cap-drop"),
    "new privileges": without("--security-opt=no-new-privileges"),
    "system call filter": replaced("--security-opt=seccomp", "--security-opt=seccomp=unconfined"),
    "scratch size": replaced("--tmpfs=/tmp", "--tmpfs=/tmp:rw,noexec,nosuid,nodev,size=128m"),
    "output programs": replaced("--tmpfs=/output", "--tmpfs=/output:rw,exec,nosuid,nodev,size=16m"),
}


@pytest.mark.parametrize("restriction", [None, *RESTRICTIONS])
def test_readiness_fails_when_the_engine_ignores_a_restriction(
    environment: dict[str, Any], restriction: str | None
) -> None:
    engine = IgnoredLimit(RESTRICTIONS[restriction] if restriction else None)
    launcher = Launcher(environment["catalog"], engine, environment["directory"] / uuid4().hex)
    if restriction is None:
        launcher.ready()
        assert engine.started == len(environment["catalog"].handlers)
        return
    with pytest.raises(ServiceFault, match="launcher_"):
        launcher.ready()
    assert engine.started == 1, "the engine refused the command, so the probe found nothing"
    specification = job(environment)
    with pytest.raises(ServiceFault, match="launcher_"):
        launcher.launch(environment["agent"], {"job": specification, "input": {}})
    assert launcher.jobs == {}


def test_an_allow_all_system_call_filter_fails_readiness(
    environment: dict[str, Any], tmp_path: Path
) -> None:
    """A filter that permits everything still reports that a filter is present."""
    permissive = tmp_path / "allow.json"
    permissive.write_text('{"defaultAction": "SCMP_ACT_ALLOW"}')
    engine = IgnoredLimit(
        replaced("--security-opt=seccomp", f"--security-opt=seccomp={permissive}")
    )
    launcher = Launcher(environment["catalog"], engine, environment["directory"] / uuid4().hex)
    with pytest.raises(ServiceFault, match="launcher_"):
        launcher.ready()
    assert engine.started == 1
