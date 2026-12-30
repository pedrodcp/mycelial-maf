"""Refuse unsafe local inputs of the epoch commands before any database access."""

from __future__ import annotations

import sys
from pathlib import Path
from uuid import uuid4

import pytest

from mycelial.cli import main
from mycelial.services.operator_outputs import write_outputs
from mycelial.services.settings import ServiceFault


def test_a_broken_baseline_stops_the_command_and_names_no_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    baseline = tmp_path / f"{uuid4()}.baseline.jsonl"
    baseline.write_text("{}\n")
    baseline.chmod(0o600)
    arguments = ["--operator", str(tmp_path / "none"), "--database", "agent"]
    arguments += ["--baseline", str(baseline), "--reader", str(tmp_path / "none")]
    monkeypatch.setattr(sys, "argv", ["mycelial", "epoch", "release", *arguments])
    assert main() == 2
    printed = capsys.readouterr()
    assert printed.out == ""
    assert printed.err == "Epoch operation failed: baseline_invalid_stream.\n"


def test_outputs_are_private_and_never_replaced(tmp_path: Path) -> None:
    target = tmp_path / "next"
    write_outputs(target, {"registry.json": {"b": 1, "a": 2}})
    written = target / "registry.json"
    assert written.read_text() == '{"a":2,"b":1}'
    assert (target.stat().st_mode & 0o777, written.stat().st_mode & 0o777) == (0o700, 0o600)
    with pytest.raises(ServiceFault, match="output_exists"):
        write_outputs(target, {"registry.json": {}})
    assert written.read_text() == '{"a":2,"b":1}'
