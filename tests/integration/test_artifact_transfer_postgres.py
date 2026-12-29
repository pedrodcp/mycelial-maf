"""Stream a disclosed task-input artifact between two real agent services (ticket 58).

The requester submits its original-authority offer through ``disclosure-offers``,
then declares and uploads the bytes over the approved ``peer:artifact:transfer``
routes. The provider service commits a task-bound received object and its
installed reference checksum handler reads it through staged worker input.
"""

from __future__ import annotations

import hashlib
import json
import os
import platform
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785

from mycelial.policy import definition_reference
from mycelial.services.artifact_transfer_client import ArtifactTransferClient
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    decided,
    request_with_disclosure,
    timestamp,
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
from tools.identity_fixture import write_private
from tools.service_fixture import start_service

work_environment = _work_environment
allocation_case = _allocation_case
authority_environment = _authority_environment
disclosure_environment = _disclosure_environment

pytestmark = [
    pytest.mark.acceptance("A14", "A72", "A83"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_ARTIFACT_TRANSFER_INTEGRATION") != "1"
        or platform.system() != "Linux",
        reason="requires two real agent services over HTTPS and PostgreSQL",
    ),
]

ROOT = Path(__file__).resolve().parents[2]
ARTIFACT = {"artifact_input": "checksum.bytes", "acceptance": 120, "candidates": 3}
MEDIA_TYPE = "application/octet-stream"


def private_directory(path: Path) -> Path:
    path.mkdir(mode=0o700)
    return path


def install_provider(e: WorkEnvironment, *, delay: int = 0) -> ServiceSettings:
    """Install the unchanged checksum module for the harness contract, with transfer wiring."""
    fixture = e.disclosure.case[0].fixture
    script = fixture.directory / f"byte-checksum-{uuid4().hex}.py"
    source = (ROOT / "examples/reference_apps/byte_checksum.py").read_bytes()
    if delay:
        # Keep the task open for some time, without a change to its answer.
        source = source.replace(
            b"\n\ndef main(", b"\n\nimport time\n\ntime.sleep(%d)\n\n\ndef main(" % delay, 1
        )
        assert b"time.sleep" in source
    write_private(script, source)
    contract = e.contract.publication()
    registration: dict[str, Any] = {
        "handlerRef": {"name": "reference-checksum", "version": "1", "sha256": "0" * 64},
        "role": "capability",
        "imageDigest": "sha256:" + hashlib.sha256(script.read_bytes()).hexdigest(),
        "launchProfileRef": {"name": "trusted-python", "version": "1", "sha256": "a" * 64},
        "entrypointAlias": "main",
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
                "handlers": [{"registration": registration, "script": str(script), "adapters": []}],
            }
        ),
    )
    e.policies.register("custom_handler", registration, command_id=uuid4())
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    base = fixture.directory / f"received-{uuid4().hex}"
    base.mkdir(mode=0o700)
    return e.settings.model_copy(
        update={
            "worker_catalog": str(catalog),
            "artifact_volume": str(private_directory(base / "artifacts")),
            "worker_staging_root": str(private_directory(base / "staging")),
        }
    )


def accepted_artifact_task(e: WorkEnvironment, data: bytes) -> tuple[dict[str, Any], Any]:
    """Register original bytes at the requester and get a task accepted for them."""
    base, _, owner, _, _, _ = e.disclosure.case
    content = e.disclosure.origins.register_original(
        owner,
        uuid4(),
        data,
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    message, permission = request_with_disclosure(
        e,
        accept_seconds=60,
        input_seconds=90,
        complete_seconds=150,
        metadata={"mediaType": MEDIA_TYPE, "sizeBytes": len(data)},
    )
    e.client.deliver(message, disclosure_receipt=permission)
    decision = decided(e, UUID(message["payload"]["requestId"]))
    assert decision["decision"] == "accepted", decision
    task = e.client.task(UUID(decision["taskRef"]["taskId"]))
    reference = {
        "ownerAgentId": base.fixture.agent_id,
        "artifactId": content.origin_ref["artifactId"],
        "sha256": hashlib.sha256(data).hexdigest(),
        "mediaType": MEDIA_TYPE,
    }
    deliver_input(e, task, {"artifactRef": reference})
    return task, content


def deliver_input(e: WorkEnvironment, task: dict[str, Any], value: dict[str, Any]) -> None:
    """Send the JSON task input (naming the artifact) with its own disclosure."""
    base = e.disclosure.case[0]
    delivery: dict[str, Any] = {"kind": "inline", "input": value}
    content = e.disclosure.origins.register_original(
        e.disclosure.case[2],
        uuid4(),
        rfc8785.dumps(delivery),
        classification="internal",
        delete_by=datetime.now(UTC) + timedelta(minutes=10),
        allow_minimal_control=True,
    )
    terms = task["acceptedTerms"]
    message: dict[str, Any] = {
        "protocolVersion": "1",
        "kind": "task.input",
        "messageId": str(uuid4()),
        "sentAt": timestamp(datetime.now(UTC)),
        "networkId": e.settings.network_id,
        "senderAgentId": base.fixture.agent_id,
        "recipientAgentId": e.settings.instance_id,
        "payload": {"taskRef": task["taskRef"], "delivery": delivery},
    }
    receipt = offer(e, task, content, message["messageId"], terms["inputDueBy"])
    e.client.deliver(message, disclosure_receipt=receipt)


def task_context(task: dict[str, Any]) -> dict[str, Any]:
    terms = task["acceptedTerms"]
    return {
        "kind": "task",
        "taskRef": task["taskRef"],
        **{key: terms[key] for key in ("rootGoalRef", "requestId", "operationId", "completeBy")},
    }


def offer(
    e: WorkEnvironment, task: dict[str, Any], content: Any, transfer: str, complete_by: str
) -> UUID:
    """Obtain the original authority's decision and submit the offer to the provider."""
    base = e.disclosure.case[0]
    request = {
        "transferId": transfer,
        "actionId": str(uuid4()),
        "originRef": content.origin_ref,
        "senderAgentId": base.fixture.agent_id,
        "recipientAgentId": e.settings.instance_id,
        "context": task_context(task),
        "dataSha256": hashlib.sha256(content.data).hexdigest(),
        "purpose": "task.input",
        "deleteBy": content.retention["deleteBy"],
        "completeBy": complete_by,
    }
    record = e.source.request(request)
    binding = {key: value for key, value in request.items() if key != "originRef"}
    binding["originRefs"] = [content.origin_ref]
    receipt = e.preflight.offer(
        {
            "binding": binding,
            "decisions": [
                {
                    "originRef": content.origin_ref,
                    "disclosureId": record["disclosureId"],
                    "requestSha256": record["requestSha256"],
                }
            ],
        }
    )
    return UUID(receipt["receiptId"])


def transfer_client(e: WorkEnvironment, settings: ServiceSettings) -> ArtifactTransferClient:
    fixture = e.disclosure.case[0].fixture
    return ArtifactTransferClient(
        settings.public_origin, UUID(settings.instance_id), e.requester, tls=fixture.tls
    )


def declaration(task: dict[str, Any], content: Any, **changes: Any) -> dict[str, Any]:
    value = {
        "commandId": str(uuid4()),
        "artifactId": content.origin_ref["artifactId"],
        "context": task_context(task),
        "sizeBytes": len(content.data),
        "contentSha256": hashlib.sha256(content.data).hexdigest(),
        "mediaType": MEDIA_TYPE,
        "retention": content.retention,
    }
    return {**value, **changes}


def redeclare(client: ArtifactTransferClient, value: dict[str, Any]) -> None:
    """Declare again once the provider has released an aborted transfer (busy until then)."""
    deadline = time.monotonic() + 15
    while True:
        try:
            client.declare(value)
            return
        except ServiceFault as error:
            if error.code != "conflict" or time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def chunks(data: bytes, size: int = 65536) -> Any:
    parts = [data[index : index + size] for index in range(0, len(data), size)]
    return lambda: parts.pop(0) if parts else b""


def wait_result(client: WorkerClient, task_id: UUID, seconds: float = 90) -> dict[str, Any]:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        task = client.task(task_id)
        if task["lifecycle"] != "open":
            return task
        time.sleep(1)
    raise AssertionError("task did not finish")


@pytest.mark.parametrize("work_environment", [ARTIFACT], indirect=True)
def test_disclosed_artifact_streams_to_the_provider_and_its_handler_reads_it(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings = install_provider(e)
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    data = os.urandom(300_000)
    task, content = accepted_artifact_task(e, data)
    task_id = UUID(task["taskRef"]["taskId"])
    client = transfer_client(e, settings)

    # Without an offer for this exact digest and task the declaration is refused.
    with pytest.raises(ServiceFault) as unoffered:
        client.declare(declaration(task, content))
    assert unoffered.value.code == "conflict"
    # Bytes cannot be uploaded before a live declaration.
    with pytest.raises(ServiceFault) as undeclared:
        client.upload(declaration(task, content), chunks(data))
    assert undeclared.value.code == "conflict"

    offer(e, task, content, str(uuid4()), task["acceptedTerms"]["completeBy"])
    declared = declaration(task, content)
    reserved = client.declare(declared)
    assert reserved["state"] == "reserved"
    manifest = client.upload(declared, chunks(data))
    assert manifest["state"] == "available"
    assert manifest["contentSha256"] == hashlib.sha256(data).hexdigest()
    assert manifest["sizeBytes"] == len(data) and manifest["context"] == task_context(task)

    # An exact retry after commit returns the same object without another copy.
    again = declaration(task, content)
    client.declare(again)
    assert client.upload(again, chunks(data)) == manifest

    workers = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    finished = wait_result(workers, task_id)
    assert finished["lifecycle"] == "completed", finished
    assert finished["schemaValidation"]["state"] == "passed"
    result = json.loads(workers.result(task_id))
    assert result == {"sha256": hashlib.sha256(data).hexdigest(), "sizeBytes": len(data)}


@pytest.mark.parametrize("work_environment", [ARTIFACT], indirect=True)
def test_changed_short_and_oversized_uploads_commit_nothing(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings = install_provider(e)
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    data = os.urandom(200_000)
    task, content = accepted_artifact_task(e, data)
    client = transfer_client(e, settings)
    offer(e, task, content, str(uuid4()), task["acceptedTerms"]["completeBy"])

    changed = bytearray(data)
    changed[100] ^= 1
    for body in (bytes(changed), data[:-10] + b"\0" * 10):
        declared = declaration(task, content)
        client.declare(declared)
        with pytest.raises(ServiceFault):
            client.upload(declared, chunks(body))
    # A declaration of a different size or digest has no matching offer.
    with pytest.raises(ServiceFault) as mismatched:
        client.declare(declaration(task, content, contentSha256="0" * 64))
    assert mismatched.value.code == "conflict"
    # An unauthenticated upload is refused before any byte is read.
    import httpx2

    declared = declaration(task, content)
    client.declare(declared)
    uri = f"{settings.public_origin}v1/agents/{settings.instance_id}/artifacts/"
    with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as anonymous:
        response = anonymous.put(
            uri + declared["artifactId"] + "/content",
            content=data,
            headers={"Content-Type": "application/octet-stream"},
        )
    assert response.status_code == 401
    # A sender whose guard fails mid-body (withdrawn authority) aborts the stream.
    parts = chunks(data)
    sent = 0

    def interrupted() -> bytes:
        nonlocal sent
        sent += 1
        if sent > 1:
            raise ServiceFault("disclosure_unavailable", 403)
        chunk: bytes = parts()
        return chunk

    with pytest.raises(ServiceFault):
        client.upload(declared, interrupted)
    # A sender that stalls beyond the idle deadline is cut off.
    declared = declaration(task, content)
    redeclare(client, declared)
    slow = chunks(data)
    calls = 0

    def stalled() -> bytes:
        nonlocal calls
        calls += 1
        if calls == 2:
            time.sleep(35)
        chunk: bytes = slow()
        return chunk

    with pytest.raises(ServiceFault):
        client.upload(declared, stalled)
    # The correct bytes still commit afterwards: failures left nothing behind.
    declared = declaration(task, content)
    redeclare(client, declared)
    assert client.upload(declared, chunks(data))["state"] == "available"


@pytest.mark.parametrize("work_environment", [ARTIFACT], indirect=True)
def test_unconfigured_provider_refuses_artifact_transfer(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    data = b"abc"
    task, content = accepted_artifact_task(e, data)
    offer(e, task, content, str(uuid4()), task["acceptedTerms"]["completeBy"])
    with pytest.raises(ServiceFault) as refused:
        transfer_client(e, e.settings).declare(declaration(task, content))
    assert refused.value.code == "temporarily_unavailable"


@pytest.mark.parametrize("work_environment", [ARTIFACT], indirect=True)
def test_only_the_sender_reads_its_file_back_while_the_task_is_open(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings = install_provider(e, delay=25)
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    data = os.urandom(200_000)
    task, content = accepted_artifact_task(e, data)
    client = transfer_client(e, settings)
    offer(e, task, content, str(uuid4()), task["acceptedTerms"]["completeBy"])
    declared = declaration(task, content)
    client.declare(declared)
    manifest = client.upload(declared, chunks(data))
    stored = UUID(manifest["artifactRef"]["artifactId"])

    received: list[bytes] = []
    assert client.read(stored) == manifest
    assert client.download(stored, received.append) == manifest
    assert b"".join(received) == data
    # Another member of the network, and the sender's own file name, find nothing.
    other = ArtifactTransferClient(
        settings.public_origin, UUID(settings.instance_id), e.provider, tls=fixture.tls
    )
    for reader, name in (
        (other, stored),
        (client, UUID(content.origin_ref["artifactId"])),
        (client, uuid4()),
    ):
        for call in (reader.read, lambda file, use=reader: use.download(file, received.append)):
            with pytest.raises(ServiceFault) as refused:
                call(name)
            assert refused.value.code == "not_found"
    other.close()

    # After the task the file is for nobody outside the provider.
    workers = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    finished = wait_result(workers, UUID(task["taskRef"]["taskId"]))
    assert finished["lifecycle"] == "completed", finished
    workers.close()
    with pytest.raises(ServiceFault) as ended:
        client.read(stored)
    assert ended.value.code == "not_found"
    client.close()
