"""Verify that one source address cannot hold every connection of a TLS listener."""

from __future__ import annotations

import asyncio
import socket
import ssl
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
import uvicorn
from uvicorn.server import ServerState

from mycelial.services import server
from mycelial.services.http import TRANSFER_EXTENSION
from mycelial.services.server import TLSListener
from tools.identity_fixture import available_port, create_tls_files

REQUEST = b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"


async def _application(scope: Any, receive: Any, send: Any) -> None:
    if scope["path"] != "/":
        if scope["path"] == "/transfer":
            scope["extensions"][TRANSFER_EXTENSION]()
        await asyncio.sleep(0.4)
    await send(
        {"type": "http.response.start", "status": 200, "headers": [(b"content-length", b"2")]}
    )
    await send({"type": "http.response.body", "body": b"ok"})


@asynccontextmanager
async def _listener(
    directory: Path, capacity: int
) -> AsyncIterator[tuple[TLSListener, int, ssl.SSLContext]]:
    trust = create_tls_files(directory)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(directory / "tls.crt", directory / "tls.key")
    config = uvicorn.Config(_application, lifespan="off", log_config=None)
    config.load()
    port = available_port()
    listener = TLSListener("127.0.0.1", port, capacity, context, config, ServerState())
    accepting = asyncio.create_task(listener.accept())
    try:
        yield listener, port, trust
    finally:
        accepting.cancel()
        await asyncio.gather(accepting, return_exceptions=True)
        await listener.close()


async def _status(port: int, trust: ssl.SSLContext) -> bytes:
    async with asyncio.timeout(3):
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=trust, server_hostname="localhost"
        )
        try:
            writer.write(REQUEST)
            return await reader.readline()
        finally:
            writer.close()


async def _silent(
    port: int, count: int, source: str
) -> list[tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
    """Open raw connections that never start a TLS handshake."""
    return [
        await asyncio.open_connection("127.0.0.1", port, local_addr=(source, 0))
        for _ in range(count)
    ]


async def _until_held(listener: TLSListener, source: str, count: int) -> None:
    async with asyncio.timeout(3):
        while listener.sources[source] != count:
            await asyncio.sleep(0.01)


@pytest.mark.parametrize(("capacity", "share"), [(1, 1), (4, 3), (8, 6), (28, 21), (120, 90)])
def test_source_share_leaves_permits_for_other_addresses(
    tmp_path: Path, capacity: int, share: int
) -> None:
    async def run() -> None:
        async with _listener(tmp_path, capacity) as (listener, _, _):
            assert listener.source_capacity == share

    asyncio.run(run())


def test_excess_connections_are_closed_and_the_share_is_returned(tmp_path: Path) -> None:
    async def run() -> None:
        async with _listener(tmp_path, 4) as (listener, port, trust):
            held = await _silent(port, 3, "127.0.0.1")
            await _until_held(listener, "127.0.0.1", 3)
            excess = await _silent(port, 1, "127.0.0.1")
            async with asyncio.timeout(3):
                # Closed at once, well before the 5 s handshake limit.
                assert await excess[0][0].read(1) == b""
            assert listener.sources["127.0.0.1"] == 3
            for _, writer in held + excess:
                writer.close()
            async with asyncio.timeout(3):
                while listener.sources:
                    await asyncio.sleep(0.01)
            assert await _status(port, trust) == b"HTTP/1.1 200 OK\r\n"

    asyncio.run(run())


@pytest.mark.skipif(sys.platform != "linux", reason="needs a second loopback address")
def test_one_silent_address_cannot_lock_out_another(tmp_path: Path) -> None:
    async def run() -> None:
        async with _listener(tmp_path, 4) as (listener, port, trust):
            silent = await _silent(port, 3, "127.0.0.2")
            await _until_held(listener, "127.0.0.2", 3)
            flood = asyncio.create_task(_reconnect(port))
            try:
                for _ in range(5):
                    assert await _status(port, trust) == b"HTTP/1.1 200 OK\r\n"
            finally:
                flood.cancel()
                await asyncio.gather(flood, return_exceptions=True)
                for _, writer in silent:
                    writer.close()

    async def _reconnect(port: int) -> None:
        while True:
            for reader, writer in await _silent(port, 1, "127.0.0.2"):
                try:
                    await reader.read(1)
                except ConnectionError:
                    pass
                writer.close()

    asyncio.run(run())


@pytest.mark.parametrize(("path", "answered"), [("/slow", False), ("/transfer", True)])
def test_only_an_admitted_transfer_outlives_the_request_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, path: str, answered: bool
) -> None:
    monkeypatch.setattr(server, "REQUEST_SECONDS", 0.2)

    async def run() -> None:
        async with _listener(tmp_path, 4) as (_, port, trust), asyncio.timeout(3):
            reader, writer = await asyncio.open_connection(
                "127.0.0.1", port, ssl=trust, server_hostname="localhost"
            )
            writer.write(f"GET {path} HTTP/1.1\r\nHost: localhost\r\n\r\n".encode())
            await writer.drain()
            assert bool(await reader.read(64)) is answered
            writer.close()

    asyncio.run(run())


def test_an_answer_body_does_not_wait_for_the_caller(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    options: list[int] = []
    connected = server.DeadlineH11Protocol.connection_made

    def record(protocol: server.DeadlineH11Protocol, transport: asyncio.BaseTransport) -> None:
        peer = transport.get_extra_info("socket")
        options.append(peer.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY))
        connected(protocol, transport)

    monkeypatch.setattr(server.DeadlineH11Protocol, "connection_made", record)

    async def run() -> None:
        async with _listener(tmp_path, 4) as (_, port, trust):
            assert await _status(port, trust) == b"HTTP/1.1 200 OK\r\n"

    asyncio.run(run())
    assert len(options) == 1 and options[0] != 0
