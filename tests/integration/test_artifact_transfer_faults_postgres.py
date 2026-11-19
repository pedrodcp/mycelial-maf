"""Exercise live input-transfer races through the actual peer HTTPS routes."""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from uuid import UUID, uuid4

import httpx2
import pytest
from sqlalchemy import text

from mycelial.identity import create_dpop_proof
from mycelial.services.artifact_transfer_client import ArtifactTransferClient
from mycelial.services.received_artifacts import received_artifact_id
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_client import WorkerClient
from tests.integration.test_artifact_transfer_postgres import (
    ARTIFACT,
    accepted_artifact_task,
    allocation_case,
    authority_environment,
    chunks,
    declaration,
    disclosure_environment,
    install_provider,
    offer,
    transfer_client,
    work_environment,
)
from tests.integration.test_artifact_transfer_postgres import (
    pytestmark as transfer_marks,
)
from tests.integration.test_work_postgres import WorkEnvironment
from tools.service_fixture import start_service

pytestmark = transfer_marks

__all__ = [
    "allocation_case",
    "authority_environment",
    "disclosure_environment",
    "work_environment",
]


def paused_chunks(data: bytes) -> tuple[Callable[[], bytes], threading.Event, threading.Event]:
    """Stop after one real chunk so an independent control operation can interleave."""
    entered, release = threading.Event(), threading.Event()
    source = chunks(data)
    calls = 0

    def read() -> bytes:
        nonlocal calls
        calls += 1
        if calls == 2:
            entered.set()
            if not release.wait(15):
                raise ServiceFault("synthetic_interleave_timeout")
        value: bytes = source()
        return value

    return read, entered, release


@pytest.mark.parametrize("work_environment", [ARTIFACT], indirect=True)
def test_input_transfer_fences_wrong_peer_scope_duplicates_revocation_and_cancellation(
    work_environment: WorkEnvironment,
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    settings = install_provider(e)
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = transfer_client(e, settings)
    workers = WorkerClient(
        settings.control_origin, UUID(settings.instance_id), e.policies.session, tls=fixture.tls
    )
    try:
        for fault in ("revoke", "cancel"):
            data = os.urandom(300_000)
            task, content = accepted_artifact_task(e, data)
            task_id = UUID(task["taskRef"]["taskId"])
            source_ref: dict[str, Any] = {
                "ownerAgentId": fixture.agent_id,
                "artifactId": str(content.artifact_id),
                "sha256": content.origin_ref["sha256"],
            }
            local = received_artifact_id(settings.instance_id, task_id, source_ref)
            offer(e, task, content, str(uuid4()), task["acceptedTerms"]["completeBy"])
            declared = declaration(task, content)
            wrong_context = {
                **declared["context"],
                "taskRef": {**task["taskRef"], "taskId": str(uuid4())},
            }
            with pytest.raises(ServiceFault, match="conflict|forbidden"):
                client.declare({**declared, "context": wrong_context})
            wrong = ArtifactTransferClient(
                settings.public_origin, UUID(settings.instance_id), e.provider, tls=fixture.tls
            )
            try:
                with pytest.raises(ServiceFault, match="conflict|forbidden"):
                    wrong.declare(declared)
            finally:
                wrong.close()
            client.declare(declared)
            uri = f"{client.base}/{content.artifact_id}/content"
            token = e.requester.fetch_token("peer:task:read")
            proof = create_dpop_proof(e.requester.proof_key, "PUT", uri, access_token=token.value)
            with httpx2.Client(verify=fixture.tls, trust_env=False, timeout=10) as unauthorized:
                response = unauthorized.put(
                    uri,
                    content=data,
                    headers={
                        "Authorization": "DPoP " + token.value,
                        "DPoP": proof,
                        "Content-Type": "application/octet-stream",
                    },
                )
            assert response.status_code in {401, 403}
            paused, entered, release = paused_chunks(data)
            with ThreadPoolExecutor(max_workers=1) as pool:
                uploading = pool.submit(client.upload, declared, paused)
                try:
                    assert entered.wait(15)
                    # Wait for the receiver's reservation, which is made only
                    # after its initial online original-authority claim. A
                    # sender-side pause alone does not establish that ordering.
                    deadline = time.monotonic() + 15
                    while True:
                        with e.operator.begin() as connection:
                            state = connection.execute(
                                text("SELECT state FROM control.artifacts WHERE artifact_id=:id"),
                                {"id": local},
                            ).scalar_one_or_none()
                        if state == "receiving":
                            break
                        assert time.monotonic() < deadline, "receiver did not reserve input"
                        time.sleep(0.05)
                    duplicate = transfer_client(e, settings)
                    try:
                        with pytest.raises(ServiceFault, match="conflict"):
                            duplicate.declare(declared)
                        with pytest.raises(ServiceFault):
                            duplicate.upload(declared, chunks(data))
                    finally:
                        duplicate.close()
                    if fault == "revoke":
                        e.disclosure.origins.set_consent(
                            e.disclosure.case[2],
                            content.artifact_id,
                            expected_revision=content.revision,
                            allowed=False,
                        )
                    else:
                        current = workers.task(task_id)
                        workers.cancel(task_id, current["revision"], command_id=uuid4())
                finally:
                    release.set()
                with pytest.raises(ServiceFault):
                    uploading.result(timeout=30)
            with e.operator.begin() as connection:
                assert (
                    connection.execute(
                        text("SELECT 1 FROM control.origin_contents WHERE artifact_id=:id"),
                        {"id": local},
                    ).scalar_one_or_none()
                    is None
                )
            current = workers.task(task_id)
            workers.cancel(task_id, current["revision"], command_id=uuid4())
    finally:
        client.close()
