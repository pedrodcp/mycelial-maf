"""Check the host-process fixture without a database, an issuer or a service."""

from __future__ import annotations

import json
import platform
import sys
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from tools.identity_fixture import real_services_host
from tools.native_host import (
    POSTGRES_VARIABLE,
    PROCESSES_VARIABLE,
    NativeHost,
    installed_directory,
)

RUNNING = ("inspect", "--format", "{{json .State.Running}}", "one")
WAIT = "import time; time.sleep(60)"
STUBBORN = (
    "import pathlib, signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
    "pathlib.Path('ready').touch(); time.sleep(60)"
)


@pytest.fixture
def host(tmp_path: Path) -> Iterator[NativeHost]:
    value = NativeHost(tmp_path)
    yield value
    value.close()


def running(host: NativeHost) -> bool:
    return bool(json.loads(host.command(*RUNNING)))


def test_process_follows_the_container_verbs(host: NativeHost, tmp_path: Path) -> None:
    host.launch("one", [sys.executable, "-c", WAIT], directory=tmp_path)
    first = host.processes["one"].running
    assert first is not None and running(host)
    host.command("start", "one")
    assert host.processes["one"].running is first
    host.command("stop", "--time", "5", "one")
    assert not running(host)
    host.command("stop", "--time", "5", "one")
    host.command("start", "one")
    assert running(host)
    host.command("restart", "--time", "5", "one")
    second = host.processes["one"].running
    assert second is not None and second.pid != first.pid and running(host)
    host.command("kill", "one")
    assert not running(host)
    host.command("rm", "--force", "--volumes", "one")
    assert host.processes == {}


def test_stop_ends_a_program_that_ignores_the_request(host: NativeHost, tmp_path: Path) -> None:
    host.launch("one", [sys.executable, "-c", STUBBORN], directory=tmp_path)
    deadline = time.monotonic() + 30
    while not (tmp_path / "ready").exists():
        assert time.monotonic() < deadline
        time.sleep(0.05)
    host.command("stop", "--time", "1", "one")
    assert not running(host)


def test_container_only_verb_fails(host: NativeHost, tmp_path: Path) -> None:
    host.launch("one", [sys.executable, "-c", WAIT], directory=tmp_path)
    for arguments in (
        ("inspect", "--format", "{{json .HostConfig}}", "one"),
        ("volume", "create", "one"),
        ("exec", "one", "python"),
    ):
        with pytest.raises(RuntimeError, match="native_fixture_operation_unsupported"):
            host.command(*arguments)


def test_program_gets_no_secret_of_the_test_shell(
    host: NativeHost, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MYCELIAL_UNRELATED", "value")
    host.launch("one", [sys.executable, "-c", WAIT], directory=tmp_path, environment={"KC_DB": "x"})
    environment = host.processes["one"].environment
    assert "MYCELIAL_UNRELATED" not in environment
    assert environment["KC_DB"] == "x"


def test_process_mode_is_an_explicit_choice(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(platform, "system", lambda: "Darwin")
    monkeypatch.delenv(PROCESSES_VARIABLE, raising=False)
    assert not real_services_host()
    monkeypatch.setenv(PROCESSES_VARIABLE, "1")
    assert real_services_host()
    monkeypatch.setenv(POSTGRES_VARIABLE, str(tmp_path / "missing"))
    with pytest.raises(RuntimeError, match="native_fixture_program_missing"):
        installed_directory(POSTGRES_VARIABLE)
