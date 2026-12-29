"""The surface record names methods and commands and never keeps private values."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest

from mycelial.services.goal_client import GoalClient
from mycelial.services.settings import ServiceFault
from tools.surface_coverage import SurfaceRecorder, command_name, commands, main, sdk_methods


def test_the_surface_has_each_client_method_and_each_single_command() -> None:
    methods, names = sdk_methods(), commands()
    assert {"GoalClient.submit", "WorkClient.task", "DiagnosticsClient.read"} <= set(methods)
    assert not any(name.endswith((".close", ".__init__")) for name in methods)
    assert {"serve", "goal show", "database migrate", "backup verify"} <= set(names)
    assert "goal" not in names


def test_the_recorder_keeps_only_names_and_results(monkeypatch: pytest.MonkeyPatch) -> None:
    def submit(self: GoalClient, body: dict[str, str]) -> dict[str, str]:
        if body["private"] == "refused":
            raise ServiceFault("forbidden", 403)
        return body

    monkeypatch.setattr(GoalClient, "submit", submit)
    original = subprocess.run
    recorder = SurfaceRecorder()
    recorder.start()
    try:
        client = object.__new__(GoalClient)
        assert client.submit({"private": "value"}) == {"private": "value"}
        with pytest.raises(ServiceFault, match="forbidden"):
            client.submit({"private": "refused"})
        command = [sys.executable, "-m", "mycelial", "goal", "show", "--profile", "private"]
        assert subprocess.run(command, capture_output=True, check=False).returncode != 0
        subprocess.run([sys.executable, "-c", "pass"], check=True)
    finally:
        recorder.stop()
    assert recorder.uses == {
        ("sdk", "GoalClient.submit", "accepted"),
        ("sdk", "GoalClient.submit", "refused"),
        ("cli", "goal show", "refused"),
    }
    assert GoalClient.submit is submit and subprocess.run is original


def test_only_the_installed_command_has_a_command_name() -> None:
    names = commands()
    assert command_name(["/venv/bin/mycelial", "goal", "show", "--json"], names) == "goal show"
    assert command_name(["mycelial", "serve", "--config", "x"], names) == "serve"
    container = ["/usr/bin/docker", "run", "--detach", "image", "serve", "--config", "x"]
    assert command_name(container, names) == "serve"
    assert command_name(["mycelial", "--version"], names) is None
    assert command_name(["git", "show"], names) is None
    assert command_name("mycelial goal show", names) is None


def test_a_name_without_accepted_use_is_a_gap(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    complete = [["sdk", name, "accepted"] for name in sdk_methods()]
    complete += [["cli", name, "accepted"] for name in commands()]
    record = tmp_path / "surface.json"
    record.write_text(json.dumps(complete))
    assert main([str(record)]) == 0
    record.write_text(json.dumps([*complete[1:], [*complete[0][:2], "refused"]]))
    assert main([str(record)]) == 1
    assert f"{complete[0][1]}: refused" in capsys.readouterr().out
