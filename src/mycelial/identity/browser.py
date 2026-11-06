"""Run system-browser login with a bounded IPv4 loopback callback listener."""

from __future__ import annotations

import hmac
import socket
import time
import webbrowser
from collections.abc import Callable
from urllib.parse import parse_qs, urlsplit

from mycelial.identity.client import BoundAccessToken
from mycelial.identity.human import HumanLogin
from mycelial.identity.models import IdentityDenied


def browser_login(
    login: HumanLogin, *, open_browser: Callable[[str], bool] | None = None
) -> BoundAccessToken:
    """Listen before opening the browser; never print codes, URLs or request headers.

    The IdP must register the literal 127.0.0.1 callback with a variable native
    application port. No all-interface listener, hostname resolution or proxy is used.
    Unrelated loopback requests cannot consume a pending transaction's secret state.
    """
    opener = open_browser or webbrowser.open
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(4)
        port = listener.getsockname()[1]
        redirect = f"http://127.0.0.1:{port}/callback"
        attempt = login.begin(redirect)
        if not opener(attempt.authorization_url):
            raise IdentityDenied("system_browser_unavailable")
        for _ in range(32):
            remaining = attempt.deadline - time.monotonic()
            if remaining <= 0:
                break
            listener.settimeout(remaining)
            try:
                connection, _ = listener.accept()
            except TimeoutError:
                break
            with connection:
                connection.settimeout(min(1, remaining))
                try:
                    target = _callback_target(connection, f"127.0.0.1:{port}")
                    parsed = urlsplit(target)
                    parameters = parse_qs(parsed.query, max_num_fields=8)
                    state = parameters.get("state", [])
                    matches = (
                        parsed.path == "/callback"
                        and len(state) == 1
                        and state[0].isascii()
                        and hmac.compare_digest(state[0], attempt.state)
                    )
                    if not matches:
                        _reply(connection, "400 Bad Request", b"Invalid login callback.")
                        continue
                    # Reply before any token I/O. The generic browser page contains
                    # no secrets, request reflections, scripts or external resources.
                    _reply(connection, "200 OK", b"Login callback received. Return to the CLI.")
                    return login.complete(attempt, f"http://127.0.0.1:{port}{target}")
                except OSError, ValueError, UnicodeError:
                    continue
        raise IdentityDenied("browser_login_timeout")


def _callback_target(connection: socket.socket, host: str) -> str:
    data = bytearray()
    deadline = time.monotonic() + 1
    while b"\r\n\r\n" not in data:
        if time.monotonic() >= deadline:
            raise ValueError("callback_timeout")
        chunk = connection.recv(min(2048, 16385 - len(data)))
        if not chunk:
            raise ValueError("callback_incomplete")
        data.extend(chunk)
        if len(data) > 16384:
            raise ValueError("callback_headers_too_large")
    lines = bytes(data).split(b"\r\n")
    request = lines[0].decode("ascii").split(" ")
    if len(request) != 3 or request[0] != "GET" or request[2] not in {"HTTP/1.0", "HTTP/1.1"}:
        raise ValueError("callback_method_rejected")
    target = request[1]
    if len(target) > 8192 or not target.startswith("/callback?"):
        raise ValueError("callback_target_rejected")
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if not line:
            break
        name, separator, value = line.decode("ascii").partition(":")
        name = name.lower()
        if not separator or name in headers or len(headers) >= 64:
            raise ValueError("callback_headers_rejected")
        headers[name] = value.strip()
    if (
        headers.get("host") != host
        or "transfer-encoding" in headers
        or headers.get("content-length", "0") != "0"
    ):
        raise ValueError("callback_host_or_body_rejected")
    return target


def _reply(connection: socket.socket, status: str, body: bytes) -> None:
    headers = (
        f"HTTP/1.1 {status}\r\n"
        "Content-Type: text/plain; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Cache-Control: no-store\r\nReferrer-Policy: no-referrer\r\n"
        "Content-Security-Policy: default-src 'none'; frame-ancestors 'none'\r\n"
        "Connection: close\r\n\r\n"
    )
    connection.sendall(headers.encode() + body)
