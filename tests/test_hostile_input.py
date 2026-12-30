"""Hostile schemas, values, names and addresses stay data inside fixed bounds."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from mycelial.broker import OperationManifest
from mycelial.broker_http import BrokerHttp, DispatchDenied, SendAuthority
from mycelial.launcher import LauncherCatalog
from mycelial.policy import definition_reference
from mycelial.schema_validation import validate_instance, validate_schemas
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body

pytestmark = pytest.mark.acceptance("A52", "A53", "A72", "A79")


def branching(depth: int) -> dict[str, Any]:
    """Each level refers to the next one twice, so a check takes 2**depth steps."""
    definitions: dict[str, Any] = {
        f"d{level}": {"allOf": [{"$ref": f"#/$defs/d{level + 1}"}] * 2} for level in range(depth)
    }
    definitions[f"d{depth}"] = {"type": "string"}
    return {"$ref": "#/$defs/d0", "$defs": definitions}


EXPENSIVE: dict[str, tuple[dict[str, Any], Any]] = {
    "pattern": ({"type": "string", "pattern": "^(a+)+$"}, "a" * 40 + "!"),
    "property name pattern": ({"patternProperties": {"^(a|aa)+$": False}}, {"a" * 60 + "!": 1}),
    "nested alternatives": ({"pattern": "^(([a-z])+.)+[A-Z]([a-z])+$"}, "a" * 60),
    "branching references": (branching(30), "x"),
    "unique large objects": (
        {"uniqueItems": True},
        [{"k": [index, {"v": index}]} for index in range(20000)],
    ),
}


@pytest.fixture
def usable_afterwards() -> Iterator[None]:
    """One hostile check must not hold the only checking place."""
    yield
    validate_instance({"type": "boolean"}, True)


@pytest.mark.parametrize("name", EXPENSIVE)
def test_an_expensive_schema_is_stopped_and_the_next_check_works(
    name: str, usable_afterwards: None
) -> None:
    schema, value = EXPENSIVE[name]
    started = time.monotonic()
    with pytest.raises(ServiceFault, match="rate_limited"):
        validate_instance(schema, value)
    assert time.monotonic() - started < 8


@pytest.mark.parametrize(
    "schema",
    [
        {"$ref": "https://attacker.example/schema.json"},
        {"$ref": "file:///etc/passwd"},
        {"$dynamicRef": "https://attacker.example/schema.json#node"},
        {"$id": "https://attacker.example/", "$ref": "other.json"},
        {"properties": {"a": {"$ref": "http://169.254.169.254/latest/meta-data"}}},
        {"$schema": "https://attacker.example/dialect"},
        {"$ref": "#/$defs/missing"},
        {"pattern": "("},
        {"pattern": "(?P<a>x)(?P<a>y)"},
        {"type": "command"},
    ],
    ids=lambda schema: next(iter(schema)),
)
def test_a_schema_cannot_name_an_outside_document(
    schema: dict[str, Any], usable_afterwards: None
) -> None:
    with pytest.raises(ServiceFault, match="invalid_request"):
        validate_schemas([schema])


def test_an_endless_schema_and_an_oversized_schema_are_refused(usable_afterwards: None) -> None:
    with pytest.raises(ServiceFault, match="invalid_request|rate_limited"):
        validate_instance({"$ref": "#"}, {})
    with pytest.raises(ServiceFault, match="payload_too_large"):
        validate_schemas([{"description": "x" * 262144}])
    with pytest.raises(ServiceFault, match="payload_too_large"):
        validate_instance({}, "x" * 1048576)


@pytest.mark.parametrize(
    "body",
    [
        b'{"a":{"b":1,"b":2}}',
        b'{"a":1,"\\u0061":2}',
        b'{"a":' + b'{"a":' * 40 + b"1" + b"}" * 41,
        b'{"a":' + b"[" * 200000 + b"]" * 200000 + b"}",
        b'{"a":Infinity}',
        b'{"a":1e999}',
        b'{"a":' + b"9" * 5000 + b"}",
        b'{"a":"\\ud800"}',
        b'{"a":"\\u0000"}',
        b'{"a":"\xff"}',
        '{"a":1}'.encode("utf-16"),
        '{"a":1}'.encode("utf-32-le"),
        b'\xef\xbb\xbf{"a":1}',
        b'{"a":1} {"b":2}',
        b'{"a":1',
        b"[]",
        b"",
    ],
    ids=[
        "nested duplicate",
        "escaped duplicate",
        "deep",
        "very deep",
        "infinity",
        "number overflow",
        "long integer",
        "lone surrogate",
        "null character",
        "invalid utf-8",
        "utf-16",
        "utf-32",
        "byte order mark",
        "two documents",
        "cut",
        "array",
        "empty",
    ],
)
def test_ambiguous_json_is_refused(body: bytes) -> None:
    with pytest.raises(ServiceFault) as refused:
        decode_body(body)
    assert refused.value.status in {400, 413}


def manifest(**changes: Any) -> OperationManifest:
    return OperationManifest.model_validate(
        {
            "name": "ledger",
            "version": "1",
            "origin": "https://ledger.example/",
            "method": "POST",
            "path_families": ("/effects/",),
            "input_schema": True,
            "output_schema": True,
            "retry_safety": "no_automatic_repeat",
            **changes,
        }
    )


@pytest.mark.parametrize(
    "address",
    [
        "169.254.169.254",
        "::ffff:169.254.169.254",
        "::ffff:a9fe:a9fe",
        "::169.254.169.254",
        "64:ff9b::a9fe:a9fe",
        "64:ff9b:1::a9fe:a9fe",
        "2002:a9fe:a9fe::",
        "2001:0:a9fe:a9fe::1",
        "100.100.100.200",
        "192.0.0.192",
        "fd00:ec2::254",
        "fec0::1",
        "fe80::1%eth0",
        "0.0.0.0",  # noqa: S104 - a refused destination, not a listener
        "0.0.0.1",
        "::",
        "127.1",
        "0177.0.0.1",
        "2130706433",
        "0x7f000001",
        "255.255.255.255",
        "metadata.google.internal",
        "",
    ],
)
def test_no_spelling_of_a_private_address_is_a_destination(address: str) -> None:
    with pytest.raises(ServiceFault, match="destination_forbidden"):
        manifest().address(address)
    # Approval of one private address does not approve another spelling or address.
    with pytest.raises(ServiceFault, match="destination_forbidden"):
        manifest(private_addresses=("127.0.0.1", "::1")).address(address)


@pytest.mark.parametrize(
    "answers",
    [
        ["169.254.169.254"],
        ["127.0.0.1"],
        ["8.8.8.8", "169.254.169.254"],
        ["8.8.8.8", "::1"],
        ["2606:4700::1111", "::ffff:10.0.0.1"],
    ],
    ids=["metadata", "loopback", "mixed metadata", "mixed loopback", "mixed embedded"],
)
def test_a_name_server_cannot_send_the_broker_to_a_private_address(
    monkeypatch: pytest.MonkeyPatch, answers: list[str]
) -> None:
    """One private answer refuses the send, also beside a permitted answer."""
    asked, connected, approved = [], [], []

    async def resolve(host: str, port: int) -> list[str]:
        asked.append((host, port))
        return answers

    async def connect(*arguments: Any, **_: Any) -> Any:
        connected.append(arguments)
        raise OSError

    def authority() -> SendAuthority:
        approved.append(1)
        return SendAuthority(None, datetime.now(UTC) + timedelta(seconds=5))

    monkeypatch.setattr("mycelial.broker_http._resolve_addresses", resolve)
    monkeypatch.setattr(asyncio, "open_connection", connect)
    transport = BrokerHttp()
    try:
        with pytest.raises(DispatchDenied, match="destination_forbidden"):
            transport.send(
                manifest(),
                "/effects/add",
                b"{}",
                datetime.now(UTC) + timedelta(seconds=5),
                authority,
            )
    finally:
        transport.close()
    assert asked == [("ledger.example", 443)]
    assert connected == [] and approved == []


def test_a_name_that_changes_after_the_check_is_not_asked_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The connection uses the checked number, so a second name answer has no effect."""
    from tools.broker_fixture import EffectLedger

    with EffectLedger(tmp_path) as ledger:
        answers = iter([["127.0.0.1"], ["169.254.169.254"]])
        asked = []

        async def resolve(host: str, port: int) -> list[str]:
            asked.append(host)
            return next(answers)

        monkeypatch.setattr("mycelial.broker_http._resolve_addresses", resolve)
        until = datetime.now(UTC) + timedelta(seconds=10)
        approved = manifest(
            origin=ledger.origin,
            private_addresses=("127.0.0.1",),
            secret_handle="ledger",  # noqa: S106 - a public handle, never a credential value.
        )
        transport = BrokerHttp(tls=ledger.tls)

        def send() -> int:
            return transport.send(
                approved,
                "/effects/add",
                b"{}",
                until,
                lambda: SendAuthority("synthetic-secret", until),
            ).status

        try:
            assert send() == 200
            assert len(asked) == 1 and ledger.effects == [{}]
            with pytest.raises(DispatchDenied, match="destination_forbidden"):
                send()
            assert ledger.effects == [{}]
        finally:
            transport.close()


def registration() -> dict[str, Any]:
    value: dict[str, Any] = {
        "handlerRef": {"name": "fixture", "version": "1", "sha256": "0" * 64},
        "role": "policy_check",
        "imageDigest": "sha256:" + "a" * 64,
        "launchProfileRef": {"name": "restricted-linux-v1", "version": "1", "sha256": "a" * 64},
        "entrypointAlias": "fixture",
        "inputSchema": {"type": "object"},
        "outputSchema": {},
    }
    value["handlerRef"] = definition_reference(value)
    return value


@pytest.mark.parametrize(
    "change",
    [
        None,
        {"python": "python"},
        {"python": "/usr/bin/../../bin/sh"},
        {"script": "--privileged"},
        {"script": "/fixture.py\n--privileged"},
        {"script": "/fixture.py\0"},
        {"script": ["/fixture.py", "--privileged"]},
        {"mounts": ["/:/host"]},
        {"command": "sh"},
        {"registration": {"imageDigest": "attacker/image:latest"}},
        {"registration": {"imageDigest": "sha256:" + "a" * 64 + " --privileged"}},
        {"registration": {"privileged": True}},
        # A changed image or profile no longer matches the recorded handler identity.
        {"registration": {"imageDigest": "sha256:" + "b" * 64}},
        {
            "registration": {
                "launchProfileRef": {"name": "unconfined", "version": "1", "sha256": "a" * 64}
            }
        },
    ],
    ids=lambda change: json.dumps(change)[:60],
)
def test_a_catalog_entry_cannot_add_engine_options(
    tmp_path: Path, change: dict[str, Any] | None
) -> None:
    entry = {"registration": registration(), "python": "/usr/bin/python3", "script": "/fixture.py"}
    for key, value in (change or {}).items():
        entry[key] = {**registration(), **value} if key == "registration" else value
    path = tmp_path / "catalog.json"
    path.write_text(json.dumps({"version": 1, "handlers": [entry]}))
    path.chmod(0o600)
    if change is None:
        assert len(LauncherCatalog(path).handlers) == 1
        return
    with pytest.raises(ServiceFault):
        LauncherCatalog(path)
