"""Keep the test fixtures on loopback unless an operator names this host."""

from __future__ import annotations

import socket
import ssl
import subprocess
from pathlib import Path

import pytest
from cryptography import x509

from tools import identity_fixture
from tools.identity_fixture import (
    HOST_VARIABLE,
    PORTS_VARIABLE,
    IdentityFixture,
    available_port,
    create_tls_files,
    fixture_host,
    listen_address,
    origin_port,
)


def names(directory: Path) -> list[str]:
    certificate = x509.load_pem_x509_certificate((directory / "tls.crt").read_bytes())
    value = certificate.extensions.get_extension_for_class(x509.SubjectAlternativeName).value
    return value.get_values_for_type(x509.DNSName)


def test_default_is_localhost_on_loopback(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(HOST_VARIABLE, raising=False)
    monkeypatch.delenv(PORTS_VARIABLE, raising=False)
    assert (fixture_host(), listen_address()) == ("localhost", "127.0.0.1")
    assert 1024 <= origin_port() <= 65535
    assert isinstance(create_tls_files(tmp_path), ssl.SSLContext)
    assert names(tmp_path) == ["localhost"]


def test_named_host_is_in_its_certificate(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(HOST_VARIABLE, "host-b.test")
    assert (fixture_host(), listen_address()) == ("host-b.test", "0.0.0.0")  # noqa: S104
    create_tls_files(tmp_path)
    assert names(tmp_path) == ["localhost", "host-b.test"]


@pytest.mark.parametrize("value", ["", "Host", "a b", "a/b", "a:1", "-a", "a..b", "a" * 254])
def test_other_host_names_are_refused(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv(HOST_VARIABLE, value)
    with pytest.raises(ValueError, match=HOST_VARIABLE):
        fixture_host()


@pytest.mark.parametrize("address", ["127.0.0.1", "0.0.0.0"])  # noqa: S104
def test_origin_ports_stay_in_the_opened_range(
    monkeypatch: pytest.MonkeyPatch, address: str
) -> None:
    monkeypatch.delenv(HOST_VARIABLE, raising=False)
    monkeypatch.setattr(identity_fixture, "_ORIGIN_PORTS", set())
    with socket.socket() as used:
        port = available_port()
        used.bind((address, port))
        used.listen()
        monkeypatch.setenv(PORTS_VARIABLE, f"{port}-{port}")
        with pytest.raises(RuntimeError, match="fixture_origin_ports_used"):
            origin_port()
    assert origin_port() == port
    with pytest.raises(RuntimeError, match="fixture_origin_ports_used"):
        origin_port()


@pytest.mark.parametrize("value", ["", "42000", "42019-42000", "80-90", "42000-70000", "a-b"])
def test_other_port_ranges_are_refused(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv(PORTS_VARIABLE, value)
    with pytest.raises(ValueError, match=PORTS_VARIABLE):
        origin_port()


def test_failed_start_shows_the_step_but_no_command(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    fixture = object.__new__(IdentityFixture)
    fixture.containers = ["mycelial-identity-idp-0123456789abcdef"]
    monkeypatch.setattr(IdentityFixture, "docker", lambda *_, **__: "exited exit=1 memory=true")
    fixture.describe_failed_start(RuntimeError("fixture_issuer_not_ready"))
    fixture.describe_failed_start(subprocess.TimeoutExpired(["docker", "private"], 1))
    assert capsys.readouterr().out.splitlines() == [
        "fixture start failed: fixture_issuer_not_ready",
        "fixture container mycelial-identity-idp: exited exit=1 memory=true",
        "fixture start failed: TimeoutExpired",
        "fixture container mycelial-identity-idp: exited exit=1 memory=true",
    ]
