"""Qualify the mTLS/catalog/job boundary with a real rootless Linux engine."""

from __future__ import annotations

import copy
import hashlib
import http.client
import json
import os
import platform
import ssl
import threading
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

from mycelial.launcher import LauncherCatalog
from mycelial.launcher_engine import RootlessEngine
from mycelial.launcher_http import (
    LauncherClient,
    LauncherConnection,
    LauncherServer,
    RestrictedProcess,
)
from mycelial.launcher_jobs import Launcher
from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceFault
from tools.identity_fixture import ROOT

pytestmark = [
    pytest.mark.acceptance("A25", "A52", "A62", "A79"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTRICTED_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires explicit real rootless-engine/mTLS qualification",
    ),
]


def certificates(directory: Path) -> tuple[ssl.SSLContext, list[tuple[str, str]]]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "launcher fixture CA")])
    now = datetime.now(UTC)
    ca = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(key.public_key()), critical=False)
        .add_extension(
            x509.KeyUsage(False, False, False, False, False, True, True, False, False),
            critical=True,
        )
        .sign(key, hashes.SHA256())
    )
    (directory / "ca.crt").write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    identities = []
    for alias in ("server", "agent", "other", "unregistered"):
        private = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        certificate = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, alias)]))
            .issuer_name(name)
            .public_key(private.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(now + timedelta(days=1))
            .add_extension(x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(key.public_key()), critical=False
            )
            .add_extension(
                x509.ExtendedKeyUsage(
                    [
                        ExtendedKeyUsageOID.SERVER_AUTH
                        if alias == "server"
                        else ExtendedKeyUsageOID.CLIENT_AUTH
                    ]
                ),
                critical=True,
            )
            .sign(key, hashes.SHA256())
        )
        (directory / f"{alias}.crt").write_bytes(
            certificate.public_bytes(serialization.Encoding.PEM)
        )
        path = directory / f"{alias}.key"
        path.write_bytes(
            private.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
        )
        path.chmod(0o600)
        identities.append((certificate.fingerprint(hashes.SHA256()).hex(), str(uuid4())))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(cafile=directory / "ca.crt")
    context.load_cert_chain(directory / "server.crt", directory / "server.key")
    return context, identities


@pytest.fixture(scope="module")
def environment(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, Any]]:
    directory = tmp_path_factory.mktemp("restricted-workers")
    context, identities = certificates(directory)
    socket = Path(os.environ["MYCELIAL_ROOTLESS_SOCKET"])
    seccomp = ROOT / "deploy/seccomp-service.json"
    engine = RootlessEngine(socket, seccomp, hashlib.sha256(seccomp.read_bytes()).hexdigest())
    image = os.environ["MYCELIAL_LAUNCHER_IMAGE"]
    agent = identities[1][1]
    registration: dict[str, Any] = {
        "handlerRef": {"name": "restricted-fixture", "version": "1", "sha256": "0" * 64},
        "role": "capability",
        "imageDigest": image,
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
    decision = copy.deepcopy(registration)
    decision["handlerRef"]["name"] = "restricted-decision"
    decision["role"] = "policy_check"
    decision.pop("capabilityRef")
    decision["handlerRef"] = definition_reference(decision)
    from mycelial.decisions import OUTPUT_SCHEMAS

    decisions = {}
    for role in OUTPUT_SCHEMAS:
        selected = copy.deepcopy(decision)
        selected["role"] = role
        selected["handlerRef"]["name"] = "restricted-" + role
        selected["handlerRef"] = definition_reference(selected)
        decisions[role] = selected
    path = directory / "catalog.json"
    path.write_text(
        json.dumps(
            {
                "version": 1,
                "handlers": [
                    {
                        "registration": registration,
                        "python": "/usr/local/bin/python",
                        "script": "/fixture.py",
                    },
                    *[
                        {
                            "registration": selected,
                            "python": "/usr/local/bin/python",
                            "script": "/fixture.py",
                        }
                        for selected in [decision, *decisions.values()]
                    ],
                ],
            }
        )
    )
    path.chmod(0o600)
    catalog = LauncherCatalog(path)
    launcher = Launcher(catalog, engine, directory / "state")
    server = LauncherServer(("127.0.0.1", 0), launcher, context, dict(identities[1:3]))
    thread = threading.Thread(
        target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True
    )
    thread.start()
    origin = f"https://localhost:{server.server_port}/"

    def client(alias: str) -> LauncherClient:
        return LauncherClient(
            LauncherConnection(
                origin=origin,
                ca_file=str(directory / "ca.crt"),
                certificate=str(directory / f"{alias}.crt"),
                private_key=str(directory / f"{alias}.key"),
            )
        )

    try:
        yield dict(
            directory=directory,
            agent=agent,
            launcher=launcher,
            server=server,
            engine=engine,
            catalog=catalog,
            handler=next(iter(catalog.handlers.values())),
            decision=catalog.handlers[decision["handlerRef"]["sha256"]],
            decisions={
                role: catalog.handlers[selected["handlerRef"]["sha256"]]
                for role, selected in decisions.items()
            },
            client=client("agent"),
            other=client("other"),
            unregistered=client("unregistered"),
            origin=origin,
        )
    finally:
        for job in launcher.jobs.values():
            job.stop()
            if job.identifier:
                engine.command("rm", "--force", job.identifier)
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def job(e: dict[str, Any], *, seconds: int = 15) -> dict[str, Any]:
    examples = json.loads((ROOT / "docs/contracts/v1/execution-examples.json").read_text())
    body: dict[str, Any] = copy.deepcopy(examples["valid"][0]["data"])
    body.update(
        jobId=str(uuid4()),
        agentId=e["agent"],
        inputRefs=[],
        state="starting",
        completeBy=(datetime.now(UTC) + timedelta(seconds=seconds))
        .isoformat()
        .replace("+00:00", "Z"),
    )
    registration = e["handler"].registration
    for key in ("handlerRef", "launchProfileRef"):
        body[key] = copy.deepcopy(registration[key])
    body["contractRef"] = copy.deepcopy(registration["capabilityRef"])
    body["context"]["completeBy"] = body["completeBy"]
    body["context"]["taskRef"]["agentId"] = e["agent"]
    return body


def test_real_rootless_confinement_is_required(environment: dict[str, Any]) -> None:
    environment["launcher"].ready()
    environment["client"].ready()
    rootful = RootlessEngine(
        Path("/var/run/docker.sock"),
        ROOT / "deploy/seccomp-service.json",
        hashlib.sha256((ROOT / "deploy/seccomp-service.json").read_bytes()).hexdigest(),
    )
    with pytest.raises(ServiceFault, match="confinement"):
        rootful.ready(environment["handler"], environment["directory"])


@pytest.mark.parametrize("value", [{"answer": 42}, {"large": "x" * 1200000}])
def test_bounded_job_returns_inline_and_staged_results(
    environment: dict[str, Any], value: Any
) -> None:
    outcome = RestrictedProcess(environment["client"]).run(
        environment["handler"], job(environment), {"mode": "echo", "value": value}
    )
    assert outcome.execution == "completed"
    assert outcome.output == value
    assert outcome.worker_instance is not None


@pytest.mark.parametrize("fault", ["extra_command", "agent", "profile", "handler", "expired"])
def test_launch_denies_unapproved_authority(environment: dict[str, Any], fault: str) -> None:
    body: dict[str, Any] = {"job": job(environment), "input": {}}
    if fault == "extra_command":
        body["command"] = "sh"
    elif fault == "agent":
        body["job"]["agentId"] = str(uuid4())
    elif fault in {"profile", "handler"}:
        body["job"]["launchProfileRef" if fault == "profile" else "handlerRef"]["sha256"] = "f" * 64
    else:
        body["job"]["completeBy"] = (
            (datetime.now(UTC) - timedelta(seconds=1)).isoformat().replace("+00:00", "Z")
        )
    with pytest.raises(ServiceFault):
        environment["client"].call("launch", body)


def test_certificate_and_session_cannot_be_substituted(environment: dict[str, Any]) -> None:
    with pytest.raises(ServiceFault, match="authority"):
        environment["unregistered"].ready()
    context = ssl.create_default_context(cafile=environment["directory"] / "ca.crt")
    connection = http.client.HTTPSConnection(
        "localhost", int(environment["origin"].split(":")[-1].rstrip("/")), context=context
    )
    try:
        with pytest.raises((OSError, http.client.HTTPException)):
            connection.request("POST", "/v1/ready", b"{}", {"Content-Type": "application/json"})
            connection.getresponse().read()
    finally:
        connection.close()
    specification = job(environment)
    launched = environment["client"].call(
        "launch", {"job": specification, "input": {"mode": "slow"}}
    )
    try:
        with pytest.raises(ServiceFault, match="authority"):
            environment["other"].call("stop", launched)
        with pytest.raises(ServiceFault, match="already_dispatched"):
            environment["client"].call("launch", {"job": specification, "input": {}})
    finally:
        assert "worker_instance" in environment["client"].call("stop", launched)


def test_host_network_credentials_and_cross_job_files_are_denied(
    environment: dict[str, Any],
) -> None:
    host_secret = environment["directory"] / "host-secret"
    host_secret.write_text("synthetic-host-private-data")
    host_secret.chmod(0o600)
    other = environment["client"].call(
        "launch",
        {
            "job": job(environment),
            "input": {"mode": "slow", "private": "other-job-private-data" * 70000},
        },
    )
    other_job = environment["launcher"].session(environment["agent"], other["session"])
    artifact = next(path for path in other_job.directory.iterdir() if not path.name.startswith("."))
    previous = os.environ.get("MYCELIAL_TEST_SECRET")
    os.environ["MYCELIAL_TEST_SECRET"] = os.urandom(24).hex()
    try:
        outcome = RestrictedProcess(environment["client"]).run(
            environment["handler"],
            job(environment),
            {
                "mode": "hostile",
                "host_path": str(host_secret),
                "credential_path": str(environment["directory"] / "agent.key"),
                "other_artifact": artifact.name,
                "other_host_path": str(artifact),
            },
        )
    finally:
        environment["client"].call("stop", other)
        if previous is None:
            os.environ.pop("MYCELIAL_TEST_SECRET", None)
        else:
            os.environ["MYCELIAL_TEST_SECRET"] = previous
    assert outcome.execution == "completed"
    assert outcome.output == {
        "uid": 65532,
        "host": False,
        "network": False,
        "socket": False,
        "readonly": True,
        "noexec": True,
        "secret": None,
        "credential": False,
        "other_job": False,
    }


@pytest.mark.parametrize(
    "mode",
    [
        "wrong_generation",
        "wrong_job",
        "replayed_sequence",
        "oversized_frame",
        "stderr_flood",
        "output_flood",
        "symlink",
    ],
)
def test_hostile_channels_fail_without_actions(environment: dict[str, Any], mode: str) -> None:
    calls = []
    outcome = RestrictedProcess(environment["client"]).run(
        environment["handler"],
        job(environment),
        {"mode": mode},
        action=lambda value: calls.append(value),
    )
    assert outcome.execution == "failed"
    assert calls == []


def test_action_authority_is_supplied_by_runtime_and_rechecked(environment: dict[str, Any]) -> None:
    calls = []

    def action(proposal: dict[str, Any]) -> Any:
        calls.append(proposal)
        return {"approved": True}

    outcome = RestrictedProcess(environment["client"]).run(
        environment["handler"], job(environment), {"mode": "action"}, action=action
    )
    assert outcome.execution == "completed"
    assert calls == [{"operation": "reviewed"}]
    assert outcome.output == {"approved": True}


def test_deadline_stops_worker_after_runtime_disconnect(environment: dict[str, Any]) -> None:
    launched = environment["client"].call(
        "launch", {"job": job(environment, seconds=2), "input": {"mode": "slow"}}
    )
    deadline = time.monotonic() + 10
    response = environment["client"].call("poll", launched)
    while "outcome" not in response and time.monotonic() < deadline:
        time.sleep(0.2)
        response = environment["client"].call("poll", launched)
    outcome = response["outcome"]
    assert outcome["execution"] == "failed"
    assert outcome["reason"] == "deadline_elapsed"
    assert "worker_instance" in outcome


def test_stopping_fences_queued_actions_before_runtime_dispatch(
    environment: dict[str, Any],
) -> None:
    calls: list[Any] = []
    guards = 0

    def guard() -> None:
        nonlocal guards
        guards += 1
        if guards == 2:
            time.sleep(0.5)

    try:
        RestrictedProcess(environment["client"]).run(
            environment["handler"],
            job(environment),
            {"mode": "action_then_invalid"},
            guard=guard,
            action=lambda proposal: calls.append(proposal),
        )
    except ServiceFault:
        pass
    assert calls == []


def test_decision_role_cannot_obtain_action_scope(environment: dict[str, Any]) -> None:
    specification = job(environment)
    specification["role"] = "policy_check"
    specification.pop("contractRef")
    specification["handlerRef"] = environment["decision"].registration["handlerRef"]
    calls: list[Any] = []
    outcome = RestrictedProcess(environment["client"]).run(
        environment["decision"],
        specification,
        {"mode": "action"},
        action=lambda proposal: calls.append(proposal),
    )
    assert outcome.execution == "failed"
    assert calls == []


@pytest.mark.parametrize(
    "role,output",
    [
        ("policy_check", {"effect": "allow", "reasonCode": "checked"}),
        ("planning_condition", {"outcome": "matched", "reasonCode": "checked"}),
        ("goal_check", {"outcome": "not_matched", "reasonCode": "checked"}),
        ("schema_validator", {"state": "passed", "reasonCode": "checked"}),
        ("result_validator", {"state": "unverified", "reasonCode": "no_evidence"}),
        (
            "planner",
            {
                "steps": [
                    {
                        "stepId": "one",
                        "kind": "capability",
                        "capabilityName": "echo",
                        "dependencies": [],
                        "inputBindings": [],
                    }
                ]
            },
        ),
        (
            "adapter",
            {
                "adapterRef": {"name": "installed", "version": "1", "sha256": "b" * 64},
                "path": "/reviewed",
                "parameters": {},
            },
        ),
        ("ranker", {"orderedCandidates": []}),
    ],
)
def test_fixed_decision_outputs_use_real_rootless_workers(
    environment: dict[str, Any], role: str, output: dict[str, Any]
) -> None:
    from mycelial.decisions import DecisionRunner
    from mycelial.services.worker_catalog import WorkerHandler
    from tests.test_decisions import operations

    registry, reference = operations()
    if role == "adapter":
        output = dict(output, adapterRef=reference)

    handler = environment["decisions"][role]
    specification = job(environment)
    specification.update(role=role, handlerRef=handler.registration["handlerRef"])
    specification.pop("contractRef")
    result = DecisionRunner(RestrictedProcess(environment["client"]), operations=registry).run(
        WorkerHandler(handler.registration, handler, ()),
        specification,
        {"mode": "echo", "value": output, "candidateIds": []},
        guard=lambda: None,
    )
    assert result.state == "valid"
    assert result.output == output


@pytest.mark.parametrize("mode", ["wrong_generation", "wrong_job", "replayed_sequence"])
def test_stale_decision_channels_never_create_trusted_results(
    environment: dict[str, Any], mode: str
) -> None:
    from mycelial.decisions import DecisionRunner
    from mycelial.services.worker_catalog import WorkerHandler

    handler = environment["decisions"]["policy_check"]
    specification = job(environment)
    specification.update(role="policy_check", handlerRef=handler.registration["handlerRef"])
    specification.pop("contractRef")
    result = DecisionRunner(RestrictedProcess(environment["client"])).run(
        WorkerHandler(handler.registration, handler, ()),
        specification,
        {"mode": mode},
        guard=lambda: None,
    )
    assert result.state == "deny"
    assert result.output is None


def test_decision_timer_survives_runtime_disconnect(environment: dict[str, Any]) -> None:
    handler = environment["decisions"]["policy_check"]
    specification = job(environment, seconds=30)
    specification.update(role="policy_check", handlerRef=handler.registration["handlerRef"])
    specification.pop("contractRef")
    started = time.monotonic()
    launched = environment["client"].call(
        "launch", {"job": specification, "input": {"mode": "slow"}}
    )
    deadline = started + 12
    response = environment["client"].call("poll", launched)
    while "outcome" not in response and time.monotonic() < deadline:
        time.sleep(0.1)
        response = environment["client"].call("poll", launched)
    assert response["outcome"]["execution"] == "failed"
    assert response["outcome"]["reason"] == "deadline_elapsed"
    assert "worker_instance" in response["outcome"]
    assert time.monotonic() - started < 12


def test_launcher_restart_blocks_uncertain_launch_and_never_repeats_job(
    environment: dict[str, Any],
) -> None:
    specification = job(environment)
    launched = environment["client"].call(
        "launch", {"job": specification, "input": {"mode": "slow"}}
    )
    try:
        restarted = Launcher(
            environment["catalog"], environment["engine"], environment["directory"] / "state"
        )
        with pytest.raises(ServiceFault, match="reconciliation"):
            restarted.ready()
    finally:
        environment["client"].call("stop", launched)
    restarted = Launcher(
        environment["catalog"], environment["engine"], environment["directory"] / "state"
    )
    with pytest.raises(ServiceFault, match="already_dispatched"):
        restarted.launch(environment["agent"], {"job": specification, "input": {}})


def test_requested_stop_preserves_launcher_evidence(environment: dict[str, Any]) -> None:
    specification = job(environment, seconds=30)
    running: list[float] = []

    def guard() -> None:
        # Count from the worker's start. A stop before it closes the launch instead
        # (``not_started``), and a slow machine needs over a second to launch.
        if not running and any(
            item.job["jobId"] == specification["jobId"] and item.process is not None
            for item in list(environment["launcher"].jobs.values())
        ):
            running.append(time.monotonic())
        if running and time.monotonic() - running[0] > 1:
            raise ServiceFault("task_stop_requested", 403)

    outcome = RestrictedProcess(environment["client"]).run(
        environment["handler"], specification, {"mode": "slow"}, guard=guard
    )
    assert outcome.execution == "stopped"
    assert outcome.worker_instance is not None
    assert time.monotonic() - running[0] < 15


def test_stop_reaches_launcher_while_broker_action_is_blocked(environment: dict[str, Any]) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    cancelled, release = Event(), Event()
    specification = job(environment, seconds=30)

    def guard() -> None:
        if cancelled.is_set():
            raise ServiceFault("task_stop_requested", 403)

    def action(proposal: dict[str, Any]) -> dict[str, Any]:
        cancelled.set()
        assert release.wait(15)
        return {}

    with ThreadPoolExecutor(max_workers=1) as executor:
        running = executor.submit(
            RestrictedProcess(environment["client"]).run,
            environment["handler"],
            specification,
            {"mode": "action"},
            guard=guard,
            action=action,
        )
        try:
            assert cancelled.wait(10)
            deadline = time.monotonic() + 12
            # Observe trusted engine evidence while the actual adapter callback
            # remains blocked. Polling cannot request stopping on the worker's behalf.
            while time.monotonic() < deadline:
                launched = next(
                    (
                        item
                        for item in environment["launcher"].jobs.values()
                        if item.job["jobId"] == specification["jobId"]
                    ),
                    None,
                )
                if launched is not None and launched.finished.is_set():
                    break
                time.sleep(0.1)
            assert launched is not None and "worker_instance" in launched.outcome
            assert not running.done()
        finally:
            release.set()
        assert running.result(timeout=10).execution == "stopped"


def test_close_before_launch_permanently_fences_stable_job(environment: dict[str, Any]) -> None:
    specification = job(environment)
    body = {"jobId": specification["jobId"]}
    assert environment["client"].call("close", body) == {
        "execution": "not_started",
        "launch_closed": True,
    }
    with pytest.raises(ServiceFault, match="job_already_dispatched"):
        environment["client"].call("launch", {"job": specification, "input": {"mode": "echo"}})
    assert environment["client"].call("close", body)["launch_closed"] is True


def test_checkpoint_frame_preserves_input_and_exposes_validated_state(
    environment: dict[str, Any],
) -> None:
    record = job(environment)
    record["checkpointRef"] = {"ownerAgentId": environment["agent"], "artifactId": str(uuid4())}
    outcome = RestrictedProcess(environment["client"]).run(
        environment["handler"],
        record,
        {"input": {"mode": "checkpoint"}, "checkpoint": {"next": 2}},
    )
    assert outcome.execution == "completed"
    assert outcome.output == {
        "input": {"mode": "checkpoint"},
        "checkpoint": {"next": 2},
        "resuming": True,
    }
