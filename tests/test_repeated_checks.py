"""A repeated check may be cheap, but it must never accept something that was not checked."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any
from uuid import uuid4

import pytest

from mycelial import schema_validation
from mycelial.identity import _http
from mycelial.identity._http import IdentityHttp
from mycelial.identity.models import IdentityUnavailable
from mycelial.schema_validation import validate_instance, validate_instances
from mycelial.services.settings import ServiceFault

NUMBER: dict[str, Any] = {"type": "object", "properties": {"n": {"type": "integer"}}}


@pytest.fixture
def helpers(monkeypatch: pytest.MonkeyPatch) -> list[bytes]:
    """Record the input of each real helper."""
    started: list[bytes] = []
    real = schema_validation._validate

    def run(content: bytes, **options: bool) -> None:
        started.append(content)
        real(content, **options)

    monkeypatch.setattr(schema_validation, "_validate", run)
    return started


def test_only_the_same_bytes_of_the_same_subject_need_no_new_helper(helpers: list[bytes]) -> None:
    subject = uuid4()
    validate_instance(NUMBER, {"n": 1}, subject=subject)
    validate_instance(NUMBER, {"n": 1}, subject=subject)
    assert len(helpers) == 1
    validate_instance(NUMBER, {"n": 2}, subject=subject)
    validate_instance({**NUMBER, "title": "other"}, {"n": 1}, subject=subject)
    # Another subject must not learn from the response time that the value is known.
    validate_instance(NUMBER, {"n": 1}, subject=uuid4())
    assert len(helpers) == 4
    validate_instance(NUMBER, {"n": 1})
    validate_instance(NUMBER, {"n": 1})
    assert len(helpers) == 6


def test_a_refused_value_is_checked_and_refused_each_time(helpers: list[bytes]) -> None:
    subject = uuid4()
    for _ in range(2):
        with pytest.raises(ServiceFault, match="invalid_request"):
            validate_instance(NUMBER, {"n": "1"}, subject=subject)
    assert len(helpers) == 2


def test_the_known_values_are_bounded(
    helpers: list[bytes], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(schema_validation, "_INSTANCE_CACHE_LIMIT", 1)
    subject = uuid4()
    for number in (1, 2, 1):
        validate_instance(NUMBER, {"n": number}, subject=subject)
    assert len(helpers) == 3 and len(schema_validation._VALID_INSTANCES) == 1


def test_one_helper_checks_all_values_and_refuses_any_bad_one(helpers: list[bytes]) -> None:
    validate_instances([(NUMBER, {"n": 1}), (True, None), (NUMBER, {})])
    assert len(helpers) == 1
    for position in range(3):
        checks: list[tuple[dict[str, Any] | bool, Any]] = [(NUMBER, {"n": 1})] * 3
        checks[position] = (NUMBER, {"n": "1"})
        with pytest.raises(ServiceFault, match="invalid_request"):
            validate_instances(checks)
    with pytest.raises(ServiceFault, match="invalid_request"):
        validate_instances([({"type": "unknown"}, 1)])
    for count in (0, 5):
        with pytest.raises(ServiceFault, match="invalid_request"):
            validate_instances([(NUMBER, {})] * count)


def test_values_that_are_large_together_keep_their_own_limits(helpers: list[bytes]) -> None:
    text = "x" * 600_000
    validate_instances([({"type": "string"}, text), ({"type": "string"}, text)])
    assert len(helpers) == 2
    with pytest.raises(ServiceFault, match="payload_too_large"):
        validate_instances([(True, "x" * 1_048_576)])


@pytest.fixture
def receiver() -> Iterator[tuple[HTTPServer, list[str]]]:
    """Count requests at 127.0.0.1. The path /drop reads the request and gives no answer."""
    paths: list[str] = []

    class Receiver(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            paths.append(self.path)
            if self.path != "/drop":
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
    yield server, paths
    server.shutdown()
    server.server_close()
    thread.join()


class Resolver:
    """Return the configured answers and count the lookups."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, answers: list[list[str]]) -> None:
        self.answers, self.calls = answers, 0
        monkeypatch.setattr(_http, "_resolve_addresses", self)

    async def __call__(self, hostname: str, port: int) -> list[str]:
        self.calls += 1
        return self.answers[min(self.calls, len(self.answers)) - 1]


def test_an_address_is_used_again_for_a_short_time_only(
    monkeypatch: pytest.MonkeyPatch, receiver: tuple[HTTPServer, list[str]]
) -> None:
    server, paths = receiver
    resolver = Resolver(monkeypatch, [["127.0.0.1"]])
    client = IdentityHttp()
    uri = f"http://receiver.test:{server.server_port}/data"
    try:
        for _ in range(3):
            assert client.request("GET", uri).status == 200
        assert resolver.calls == 1
        with client._state_lock:
            client._known = {
                key: (time.monotonic(), value[1]) for key, value in client._known.items()
            }
        assert client.request("GET", uri).status == 200
        assert resolver.calls == 2 and len(paths) == 4
        # A numeric address needs no lookup. A scoped one stays refused.
        assert client.request("GET", f"http://127.0.0.1:{server.server_port}/data").status == 200
        assert resolver.calls == 2
        with pytest.raises(IdentityUnavailable):
            client.request("GET", "http://[fe80::1%25lo]:1/data")
    finally:
        client.close()


def test_an_old_address_is_looked_up_again_once(
    monkeypatch: pytest.MonkeyPatch, receiver: tuple[HTTPServer, list[str]]
) -> None:
    server, paths = receiver
    # Nothing listens on 127.0.0.2.
    resolver = Resolver(monkeypatch, [["127.0.0.1"], ["127.0.0.1"], ["127.0.0.2"]])
    client = IdentityHttp()
    uri = f"http://receiver.test:{server.server_port}/data"
    key = ("receiver.test", server.server_port)
    try:
        assert client.request("GET", uri).status == 200
        client._known[key] = (time.monotonic() + 30, ["127.0.0.2"])
        assert client.request("GET", uri).status == 200
        assert resolver.calls == 2 and len(paths) == 2
        client._known[key] = (time.monotonic() + 30, ["127.0.0.2"])
        with pytest.raises(IdentityUnavailable):
            client.request("GET", uri)
        assert resolver.calls == 3
    finally:
        client.close()


def test_a_request_that_was_sent_is_never_sent_again(
    monkeypatch: pytest.MonkeyPatch, receiver: tuple[HTTPServer, list[str]]
) -> None:
    server, paths = receiver
    Resolver(monkeypatch, [["127.0.0.1"]])
    client = IdentityHttp()
    uri = f"http://receiver.test:{server.server_port}/"
    try:
        assert client.request("GET", uri + "data").status == 200
        with pytest.raises(IdentityUnavailable):
            client.request("GET", uri + "drop")
        assert paths == ["/data", "/drop"]
    finally:
        client.close()
