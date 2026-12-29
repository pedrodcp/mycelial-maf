"""An owner sends and gets private files through a real service, SDK and command."""

from __future__ import annotations

import argparse
import hashlib
import os
import platform
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from sqlalchemy import text

from mycelial.services.artifact_cli import execute_remote
from mycelial.services.artifact_client import ArtifactClient
from mycelial.services.settings import ServiceFault
from tests.integration.owner_commands import owner_commands
from tests.integration.test_work_postgres import (
    WorkEnvironment,
    session,
)
from tests.integration.test_work_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_work_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_work_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_work_postgres import (
    work_environment as work_environment,
)
from tools.human_fixture import HUMAN_AUDIENCE
from tools.service_fixture import start_service

pytestmark = pytest.mark.skipif(
    os.environ.get("MYCELIAL_ARTIFACT_TRANSFER_INTEGRATION") != "1" or platform.system() != "Linux",
    reason="requires a real agent service over HTTPS and PostgreSQL",
)


def chunks(data: bytes, size: int = 65536) -> Callable[[], bytes]:
    parts = [data[index : index + size] for index in range(0, len(data), size)]
    return lambda: parts.pop(0) if parts else b""


def refused(code: str, call: Callable[[], object]) -> None:
    with pytest.raises(ServiceFault) as error:
        call()
    assert error.value.code == code


def test_owner_file_survives_a_restart_and_refuses_every_other_declaration(
    work_environment: WorkEnvironment, tmp_path: Path
) -> None:
    e = work_environment
    fixture = e.disclosure.case[0].fixture
    agent = UUID(e.settings.instance_id)
    volume = fixture.directory / f"owner-files-{uuid4().hex}"
    volume.mkdir(mode=0o700)
    settings = e.settings.model_copy(update={"artifact_volume": str(volume)})
    scopes = ("owner:records:read", "owner:artifact:manage")
    credentials, subject = session(e.disclosure, HUMAN_AUDIENCE, scopes)
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO control.principals VALUES (:id,:issuer,:subject,:client,"
                "'owner_service',:scopes,true,:owner,:agent,:network)"
            ),
            {
                "id": uuid4(),
                "issuer": fixture.issuer,
                "subject": subject,
                "client": credentials.client_id,
                "scopes": list(scopes),
                "owner": UUID(settings.owner_id or ""),
                "agent": agent,
                "network": UUID(settings.network_id),
            },
        )
    fixture.docker("stop", "--time", "1", e.container)
    e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
    client = ArtifactClient(settings.control_origin, agent, credentials, tls=fixture.tls)
    try:
        # The command sends the file and names the policy that will keep it.
        data = os.urandom(300_000)
        source, artifact = tmp_path / "report.bin", uuid4()
        source.write_bytes(data)
        arguments = argparse.Namespace(
            operation="put",
            agent_id=agent,
            artifact_id=artifact,
            goal_id=uuid4(),
            file=source,
            media_type="application/pdf",
            classification="internal",
            delete_by=(datetime.now(UTC) + timedelta(minutes=10)).isoformat(),
        )
        sent = execute_remote(arguments, client, e.policies)
        assert sent["state"] == "available" and sent["mediaType"] == "application/pdf"
        assert execute_remote(arguments, client, e.policies) == sent
        assert client.read(artifact) == sent

        retention = sent["retention"]

        def declaration(content: bytes, **changes: Any) -> dict[str, Any]:
            options: dict[str, Any] = {
                "command_id": uuid4(),
                "owner": UUID(settings.owner_id or ""),
                "size": len(content),
                "sha256": hashlib.sha256(content).hexdigest(),
                "media_type": "text/plain",
                "classification": "internal",
                "context": sent["context"],
                "collected_at": datetime.now(UTC),
                "delete_by": datetime.now(UTC) + timedelta(minutes=10),
                "policy_ref": retention["policyRef"],
            }
            return client.declaration(changes.pop("artifact", uuid4()), **{**options, **changes})

        # Only an original file of this owner, under the active policy, is accepted.
        refused("forbidden", lambda: client.declare(declaration(b"a", owner=uuid4())))
        derived = declaration(b"a")
        derived["retention"]["sourceRefs"] = [sent["artifactRef"]]
        derived["retention"]["sourceDeleteBy"] = [retention["deleteBy"]]
        refused("forbidden", lambda: client.declare(derived))
        other_policy = {**retention["policyRef"], "version": "other"}
        refused("conflict", lambda: client.declare(declaration(b"a", policy_ref=other_policy)))
        refused("payload_too_large", lambda: client.declare(declaration(b"a", size=67108865)))
        refused("conflict", lambda: client.upload(declaration(b"a"), chunks(b"a")))
        # The same identifier can't name other bytes.
        changed = declaration(b"other", artifact=artifact)
        client.declare(changed)
        refused("conflict", lambda: client.upload(changed, chunks(b"other")))

        # Damaged bytes never become a file; the correct bytes then complete it.
        correct = declaration(b"correct")
        name = UUID(correct["artifactId"])
        client.declare(correct)
        refused("invalid_request", lambda: client.upload(correct, chunks(b"damaged")))
        refused("not_found", lambda: client.read(name))
        assert client.upload(correct, chunks(b"correct"))["state"] == "available"
        # A slow sender can take longer than the 10 seconds of an ordinary request.
        slow = declaration(b"s" * 12)
        client.declare(slow)
        letters = chunks(b"s" * 12, 1)

        def one_each_second() -> bytes:
            time.sleep(1)
            return letters()

        assert client.upload(slow, one_each_second)["sizeBytes"] == 12
        empty = declaration(b"")
        client.declare(empty)
        client.upload(empty, chunks(b""))
        nothing: list[bytes] = []
        client.download(UUID(empty["artifactId"]), nothing.append)
        assert b"".join(nothing) == b""

        # An unknown name gives nothing.
        refused("not_found", lambda: client.read(uuid4()))
        refused("not_found", lambda: client.download(uuid4(), nothing.append))

        fixture.docker("stop", "--time", "1", e.container)
        e.container = start_service(fixture, settings, os.environ["MYCELIAL_SERVICE_IMAGE"])
        target = tmp_path / "copy.bin"
        got = argparse.Namespace(operation="get", artifact_id=artifact, file=target)
        assert execute_remote(got, client, e.policies) == sent
        assert target.read_bytes() == data and target.stat().st_mode & 0o777 == 0o600
        refused("artifact_file_unavailable", lambda: execute_remote(got, client, e.policies))
        assert target.read_bytes() == data

        # The installed command does the same for a person who signs in.
        with owner_commands(fixture, e.operator, settings, tmp_path, *scopes) as owner:
            name, copy = uuid4(), tmp_path / "second.bin"
            manifest = owner.run(
                "artifact put",
                *("--artifact-id", name, "--goal-id", uuid4(), "--file", source),
                *("--classification", "internal", "--delete-by", arguments.delete_by),
            )
            assert owner.run("artifact get", "--artifact-id", name, "--file", copy) == manifest
            assert copy.read_bytes() == data and copy.stat().st_mode & 0o777 == 0o600

        # A file has a fixed end. After it, neither its manifest nor its bytes are given.
        short = declaration(b"short", delete_by=datetime.now(UTC) + timedelta(seconds=8))
        client.declare(short)
        ended = UUID(client.upload(short, chunks(b"short"))["artifactRef"]["artifactId"])
        time.sleep(8.5)
        refused("content_expired", lambda: client.read(ended))
    finally:
        client.close()
        credentials.close()
