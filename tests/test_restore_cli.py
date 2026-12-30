"""Refuse unsafe local inputs of the restore commands before any database access."""

from __future__ import annotations

import sys
from pathlib import Path
from uuid import uuid4

import pytest

from mycelial.cli import main


def _run(monkeypatch: pytest.MonkeyPatch, *arguments: str) -> int:
    monkeypatch.setattr(sys, "argv", ["mycelial", "restore", *arguments])
    return main()


def test_a_missing_file_stops_the_command_and_names_no_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    absent = str(tmp_path / "none")
    assert _run(monkeypatch, "status", "--operator", absent, "--database", "agent") != 0
    printed = capsys.readouterr()
    assert printed.out == ""
    assert printed.err.startswith("Restore operation failed: ")
    assert str(tmp_path) not in printed.err


def test_the_next_epoch_needs_the_restore_id_and_a_class_needs_its_revision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    absent = str(tmp_path / "none")
    link = ["link", "--operator", absent, "--database", "agent", "--baseline", absent]
    link += ["--reader", absent, "--registry", absent, "--journal-profile", absent]
    link += ["--keys", absent, "--output", absent]
    enable = ["enable", "--operator", absent, "--service", absent, "--class", "goals"]
    for arguments, missing in ((link, "--confirm-restore-id"), (enable, "--revision")):
        with pytest.raises(SystemExit) as stopped:
            _run(monkeypatch, *arguments)
        assert stopped.value.code == 2
        assert missing in capsys.readouterr().err
    with pytest.raises(SystemExit):
        _run(monkeypatch, *enable[:-1], "everything", "--revision", str(uuid4().int % 9))
