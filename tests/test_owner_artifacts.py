"""Bound owner file transfers without a real service."""

from __future__ import annotations

import argparse
import asyncio
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, cast
from uuid import UUID, uuid4

import httpx2
import pytest
from joserfc.jwk import ECKey, RSAKey

from mycelial.identity import ServiceTokenClient
from mycelial.services.artifact_cli import execute_remote
from mycelial.services.artifact_client import ArtifactClient
from mycelial.services.artifacts import ArtifactReader, FileDownload
from mycelial.services.http import FileResponse, IngressCapacity, open_download
from mycelial.services.settings import ServiceFault

POLICY = {"name": "policy", "version": "1", "sha256": "a" * 64}


class FakeService:
    """Answer the four owner routes for one stored file."""

    def __init__(self) -> None:
        self.agent, self.owner = uuid4(), uuid4()
        self.data = b""
        self.manifest: dict[str, Any] = {}
        self.served: bytes | None = None

    async def respond(self, request: httpx2.Request) -> httpx2.Response:
        if request.url.host == "identity.test":
            return httpx2.Response(
                200, json={"access_token": "synthetic", "token_type": "DPoP", "expires_in": 300}
            )
        body = await request.aread()
        if request.method == "POST":
            import json

            record = json.loads(body)
            self.manifest = {
                "artifactRef": {
                    "ownerAgentId": str(self.agent),
                    "artifactId": record["artifactId"],
                    "sha256": record["contentSha256"],
                },
                "state": "reserved",
                "createdAt": record["retention"]["collectedAt"],
                "revision": 1,
                **{
                    key: record[key]
                    for key in ("sizeBytes", "contentSha256", "mediaType", "context", "retention")
                },
            }
            return httpx2.Response(201, json=self.manifest)
        if request.method == "PUT":
            self.data = body
            self.manifest |= {
                "state": "available",
                "availableAt": self.manifest["createdAt"],
            }
        elif request.url.path.endswith("/content"):
            return httpx2.Response(200, content=self.data if self.served is None else self.served)
        return httpx2.Response(200, json=self.manifest)

    def activations(self, page: Any) -> dict[str, Any]:
        if page.cursor is None:
            return {"items": [{"kind": "limits", "state": "active"}], "nextCursor": "next"}
        return {
            "items": [
                {"kind": "policy", "state": "superseded"},
                {
                    "kind": "policy",
                    "state": "active",
                    "ownerId": str(self.owner),
                    "definitionRef": POLICY,
                },
            ]
        }


def test_command_moves_a_file_and_leaves_nothing_after_wrong_bytes(tmp_path: Path) -> None:
    service = FakeService()
    transport = httpx2.MockTransport(service.respond)
    credentials = ServiceTokenClient(
        "owner",
        "https://identity.test/token",
        RSAKey.generate_key(2048, parameters={"kid": "1"}),
        ECKey.generate_key("P-256"),
        transport=transport,
    )
    client = ArtifactClient("https://agent.test/", service.agent, credentials, transport=transport)
    source, target = tmp_path / "in", tmp_path / "out"
    source.write_bytes(b"x" * 70000)
    arguments = argparse.Namespace(
        operation="put",
        agent_id=service.agent,
        artifact_id=uuid4(),
        goal_id=uuid4(),
        file=source,
        media_type="text/plain",
        classification="internal",
        delete_by=(datetime.now(UTC) + timedelta(minutes=5)).isoformat(),
    )
    policies = cast(Any, service)
    try:
        sent = execute_remote(arguments, client, policies)
        assert service.data == source.read_bytes()
        assert sent["retention"]["policyRef"] == POLICY
        assert sent["retention"]["originalOwnerId"] == str(service.owner)
        get = argparse.Namespace(
            operation="get", artifact_id=UUID(sent["artifactRef"]["artifactId"]), file=target
        )
        # Too few bytes, too many bytes, and other bytes of the correct length.
        for wrong in (b"x" * 69999, b"x" * 70001, b"y" * 70000):
            service.served = wrong
            with pytest.raises(ServiceFault):
                execute_remote(get, client, policies)
            assert [path.name for path in tmp_path.iterdir()] == ["in"]
        service.served = None
        assert execute_remote(get, client, policies) == sent
        assert target.read_bytes() == source.read_bytes()
        for bad in ("2030-01-01T00:00:00", "tomorrow"):
            arguments.delete_by = bad
            with pytest.raises(ServiceFault, match="invalid_request"):
                execute_remote(arguments, client, policies)
    finally:
        client.close()
        credentials.close()


class FakeDownload:
    """Refuse the second chunk, as after the end of the owner's permission."""

    size, first = 6, b"abc"

    def __init__(self) -> None:
        self.closed = threading.Event()

    def read(self) -> bytes:
        raise ServiceFault("authority_expired", 403)

    def close(self) -> None:
        self.closed.set()


def test_late_refusal_ends_the_body_early_and_frees_the_place() -> None:
    async def exercise() -> None:
        download = FakeDownload()
        sent: list[Any] = []

        async def send(message: Any) -> None:
            sent.append(message)

        response = FileResponse(cast(FileDownload, download))
        await response(cast(Any, {"type": "http"}), cast(Any, None), send)
        headers = dict(sent[0]["headers"])
        assert headers[b"content-length"] == b"6"
        assert headers[b"content-type"] == b"application/octet-stream"
        assert headers[b"x-content-type-options"] == b"nosniff"
        # The caller sees three of six bytes and no end, so the file is not complete.
        assert [message["body"] for message in sent[1:]] == [b"abc"]
        assert sent[-1]["more_body"] is True
        assert await asyncio.to_thread(download.closed.wait, 2)

    asyncio.run(exercise())


def test_close_waits_for_a_read_that_still_runs() -> None:
    entered, release = threading.Event(), threading.Event()
    order: list[str] = []

    class Reader:
        row = {"size_bytes": 4}
        calls = 0

        def read(self) -> bytes:
            self.calls += 1
            if self.calls == 2:
                entered.set()
                release.wait(2)
                order.append("read")
            return b"ab"

        def close(self) -> None:
            order.append("close")

    download = FileDownload(cast(ArtifactReader, Reader()))
    reading = threading.Thread(target=download.read)
    reading.start()
    assert entered.wait(2)
    closing = threading.Thread(target=download.close)
    closing.start()
    closing.join(0.05)
    assert closing.is_alive()
    release.set()
    reading.join(2)
    closing.join(2)
    assert order == ["read", "close"]
    assert download.first == b"ab"


def test_file_that_opens_after_the_request_ended_is_closed() -> None:
    async def exercise() -> None:
        capacity = IngressCapacity()
        entered, release = threading.Event(), threading.Event()
        download = FakeDownload()

        def slow() -> FileDownload:
            entered.set()
            release.wait(2)
            return cast(FileDownload, download)

        opening = asyncio.create_task(open_download(capacity, slow))
        assert await asyncio.to_thread(entered.wait, 2)
        opening.cancel()
        with pytest.raises(asyncio.CancelledError):
            await opening
        assert not download.closed.is_set()
        release.set()
        assert await asyncio.to_thread(download.closed.wait, 2)
        capacity.close()

    asyncio.run(exercise())


def test_file_body_replaces_the_short_limit_of_a_request() -> None:
    class SlowDownload(FakeDownload):
        def read(self) -> bytes:
            time.sleep(0.2)
            return b"def"

    async def exercise() -> None:
        sent: list[Any] = []

        async def send(message: Any) -> None:
            sent.append(message)

        async with asyncio.timeout(0.05) as limit:
            await FileResponse(cast(FileDownload, SlowDownload()))(
                cast(Any, {"type": "http", "state": {"limit": limit}}), cast(Any, None), send
            )
        assert [message["body"] for message in sent[1:]] == [b"abc", b"def"]

    asyncio.run(exercise())
