"""Provide an isolated synthetic HTTPS side-effect ledger for broker qualification."""

from __future__ import annotations

import json
import socket
import ssl
import threading
from collections.abc import Callable
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Self

from mycelial.broker import OperationManifest
from mycelial.broker_http import BrokerHttp, BrokerResponse, DispatchDenied, SendAuthority
from tools.identity_fixture import create_tls_files


class EffectLedger:
    """Retain business effects independently from the runtime database and receipts."""

    def __init__(self, directory: Path) -> None:
        """Bind only loopback and trust a fresh private fixture certificate."""
        self.tls = create_tls_files(directory)
        self.effects: list[dict[str, object]] = []
        self.before_effect: Callable[[], None] | None = None
        self._lock = threading.Lock()
        ledger = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: object) -> None:
                pass

            def do_POST(self) -> None:
                self.close_connection = True
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 <= length <= 1048576:
                    self.send_error(413)
                    return
                body = json.loads(self.rfile.read(length))
                if self.headers.get("Authorization") != "Bearer synthetic-secret":
                    self.send_error(403)
                    return
                if self.path == "/effects/redirect":
                    self.send_response(307)
                    self.send_header("Location", ledger.origin + "effects/add")
                    self.send_header("Content-Length", "2")
                    self.end_headers()
                    self.wfile.write(b"{}")
                    return
                if ledger.before_effect is not None:
                    ledger.before_effect()
                with ledger._lock:
                    ledger.effects.append(body)
                if self.path == "/effects/lost":
                    self.connection.shutdown(socket.SHUT_RDWR)
                    return
                if self.path == "/effects/trickle":
                    self.send_response(200)
                    self.send_header("Content-Length", "40")
                    self.end_headers()
                    for _ in range(40):
                        if ledger.stopped.wait(0.1):
                            return
                        try:
                            self.wfile.write(b"x")
                            self.wfile.flush()
                        except OSError:
                            return
                    return
                content = (
                    b'{"applied":true},"ignored":42'
                    if self.path == "/effects/malformed"
                    else b'{"applied":true}'
                )
                self.send_response(500 if self.path == "/effects/failed" else 200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(content)))
                self.end_headers()
                self.wfile.write(content)

        self.stopped = threading.Event()
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(directory / "tls.crt", directory / "tls.key")
        self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.origin = f"https://localhost:{self.server.server_port}/"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> Self:
        """Start the independent destination before submitting a broker action."""
        self.thread.start()
        return self

    def __exit__(self, *args: object) -> None:
        """Close the loopback service and join its listener thread."""
        self.stopped.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class GateHttp(BrokerHttp):
    """Pause the public dispatch seam after durable claim and before real HTTPS."""

    def __init__(self, *, tls: ssl.SSLContext) -> None:
        """Keep fixture gates outside the runtime's claim and policy implementation."""
        super().__init__(tls=tls)
        self.entered = threading.Event()
        self.released = threading.Event()

    def send(
        self,
        manifest: OperationManifest,
        path: str,
        content: bytes,
        authority_ends: datetime,
        before_send: Callable[[], SendAuthority],
    ) -> BrokerResponse:
        """Wait at most ten seconds, then delegate to the unchanged real transport."""
        self.entered.set()
        if not self.released.wait(10):
            raise DispatchDenied("fixture_gate_expired")
        return super().send(manifest, path, content, authority_ends, before_send)
