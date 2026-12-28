"""Bound stalled upload inputs and failed HTTP executor admission."""

from __future__ import annotations

import asyncio
import threading
import time
from contextlib import nullcontext
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import httpx2
import pytest

from mycelial.identity import _http
from mycelial.identity._http import IdentityHttp
from mycelial.identity.models import IdentityUnavailable
from mycelial.services import http as service_http
from mycelial.services import received_transfer
from mycelial.services.http import IngressCapacity, create_app
from mycelial.services.received_transfer import ReceivedTransfers, _Declaration
from mycelial.services.settings import ServiceFault


def test_blocked_source_returns_at_deadline_and_close_does_not_join_it() -> None:
    entered, release = threading.Event(), threading.Event()

    def source() -> bytes:
        entered.set()
        release.wait(2)
        return b"x"

    async def consume(request: httpx2.Request) -> httpx2.Response:
        await request.aread()
        return httpx2.Response(200, json={})

    client = IdentityHttp(transport=httpx2.MockTransport(consume))
    started = time.monotonic()
    try:
        with pytest.raises(IdentityUnavailable):
            client.upload("https://receiver.test/data", source, 1, headers={}, deadline_seconds=0.1)
        client.close()
        assert entered.is_set()
        assert time.monotonic() - started < 0.8
    finally:
        release.set()
        client.close()


def test_expired_sources_keep_bounded_capacity_and_cannot_send_late() -> None:
    release, finished = threading.Event(), threading.Event()
    lock = threading.Lock()
    entered = returned = 0
    delivered: list[bytes] = []

    def source() -> bytes:
        nonlocal entered, returned
        with lock:
            entered += 1
        release.wait(3)
        with lock:
            returned += 1
            if returned == 4:
                finished.set()
        return b"x"

    async def consume(request: httpx2.Request) -> httpx2.Response:
        delivered.append(await request.aread())
        return httpx2.Response(200, json={})

    client = IdentityHttp(transport=httpx2.MockTransport(consume))
    try:
        for _ in range(4):
            with pytest.raises(IdentityUnavailable):
                client.upload(
                    "https://receiver.test/data", source, 1, headers={}, deadline_seconds=0.05
                )
        started = time.monotonic()
        with pytest.raises(IdentityUnavailable, match="identity_source_capacity"):
            client.upload("https://receiver.test/data", source, 1, headers={}, deadline_seconds=0.1)
        client.close()
        assert time.monotonic() - started < 0.5
        assert entered == 4 and delivered == []
    finally:
        release.set()
        client.close()
    assert finished.wait(1)
    assert delivered == []


@pytest.mark.parametrize("answer", [True, False])
def test_upload_tries_another_address_only_before_the_first_byte(
    monkeypatch: pytest.MonkeyPatch, answer: bool
) -> None:
    connections = 0

    class Receiver(BaseHTTPRequestHandler):
        def do_PUT(self) -> None:
            nonlocal connections
            connections += 1
            assert self.rfile.read(1) == b"x"
            if answer:
                self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")
            self.close_connection = True

        def log_message(self, format: str, *args: Any) -> None:
            pass

    server = HTTPServer(("127.0.0.1", 0), Receiver)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    async def resolved(hostname: str, port: int) -> list[str]:
        # Nothing listens on the first address, as on a host that has IPv6 and
        # a service that listens on IPv4 only.
        return ["::1", "127.0.0.1", "127.0.0.1"]

    monkeypatch.setattr(_http, "_resolve_addresses", resolved)
    client = IdentityHttp()
    parts = [b"x", b""]
    uri = f"http://receiver.test:{server.server_port}/data"
    try:
        if answer:
            assert client.upload(uri, lambda: parts.pop(0), 1, headers={}).status == 200
        else:
            with pytest.raises(IdentityUnavailable):
                client.upload(uri, lambda: parts.pop(0), 1, headers={})
        assert connections == 1 and parts == []
    finally:
        client.close()
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.mark.parametrize(("saturate", "trickle"), [(False, False), (True, False), (False, True)])
def test_http_upload_bounds_silent_body_and_releases_rejected_dispatch(
    monkeypatch: pytest.MonkeyPatch, saturate: bool, trickle: bool
) -> None:
    async def exercise() -> None:
        agent, sender, artifact = uuid4(), uuid4(), uuid4()
        runtime = SimpleNamespace(
            settings=SimpleNamespace(
                kind="agent",
                instance_id=str(agent),
                public_origin="https://receiver.test/",
                control_origin="https://control.test/",
            ),
            authenticate_peer=lambda *args, **kwargs: SimpleNamespace(principal_id=sender),
        )
        store = SimpleNamespace(
            pools=SimpleNamespace(ordinary=SimpleNamespace(begin=lambda: nullcontext(object())))
        )

        def receive(_offer: Any, stream: Any, **kwargs: Any) -> None:
            while stream.read():
                pass
            if not stream.complete:
                raise ServiceFault("synthetic_incomplete")

        receiver = SimpleNamespace(store=store, receive=receive)
        transfers = ReceivedTransfers(cast(Any, receiver), concurrency=1, idle_seconds=0.03)
        length = 1000000 if trickle else 1
        declaration = _Declaration(
            sender,
            cast(Any, SimpleNamespace(binding={"purpose": "task.input"})),
            {"artifactId": str(artifact), "sizeBytes": length, "retention": {}},
            time.monotonic() + 30,
        )
        transfers._declarations[(sender, str(artifact))] = declaration
        monkeypatch.setattr(received_transfer, "require_peer", lambda *args: sender)
        capacity = IngressCapacity()
        original_run = capacity.run
        occupied = 0

        async def admitted(function: Any, *args: Any, control: bool = True) -> Any:
            nonlocal occupied
            value = await original_run(function, *args, control=control)
            if saturate and function == transfers.begin:
                while capacity.ordinary_permits.acquire(blocking=False):
                    occupied += 1
            return value

        monkeypatch.setattr(capacity, "run", admitted)
        if trickle:
            monkeypatch.setattr(service_http, "MAX_UPLOAD_SECONDS", 0.08)
        app = create_app(
            cast(Any, runtime), listener="public", capacity=capacity, received_transfers=transfers
        )
        path = f"/v1/agents/{agent}/artifacts/{artifact}/content"
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "PUT",
            "scheme": "https",
            "path": path,
            "raw_path": path.encode(),
            "query_string": b"",
            "headers": [(b"host", b"receiver.test"), (b"content-length", str(length).encode())],
            "client": ("8.8.8.8", 42),
            "server": ("receiver.test", 443),
        }
        sent: list[Any] = []
        first = True

        async def body() -> dict[str, Any]:
            nonlocal first
            if trickle:
                await asyncio.sleep(0.01)
                return {"type": "http.request", "body": b"x", "more_body": True}
            if first:
                first = False
                return {
                    "type": "http.request",
                    "body": b"x" if saturate else b"",
                    "more_body": not saturate,
                }
            await asyncio.Event().wait()
            raise AssertionError("silent sender resumed")

        async def send(message: Any) -> None:
            sent.append(message)

        try:
            await asyncio.wait_for(app(cast(Any, scope), body, send), timeout=0.8)
            assert sent[0]["status"] == (429 if saturate else 408)
            # Admission must be reusable even when no commit worker ever ran.
            # A running receiver retains its slot until it stops after abort.
            await asyncio.sleep(0.05)
            retry = transfers.begin(cast(Any, object()), artifact, length)
            retry.stream.abort()
            transfers.release(declaration)
        finally:
            for _ in range(occupied):
                capacity.ordinary_permits.release()
            transfers.release(declaration)
            capacity.close()

    asyncio.run(exercise())
