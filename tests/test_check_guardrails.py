"""Verify the pre-push hook and worktree setup that keep tools/check.py running."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tools import setup_worktree

ROOT = Path(__file__).resolve().parents[1]
HOOK = ROOT / "tools" / "hooks" / "pre-push"
ZERO = "0" * 40
SHA = "a" * 40


def repository_with_hook(tmp_path: Path, check_body: str) -> Path:
    """Create a Git repository holding the hook and a stub tools/check.py."""
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)  # noqa: S607
    (tmp_path / "tools").mkdir()
    (tmp_path / "tools" / "check.py").write_text(check_body, encoding="utf-8")
    shutil.copy2(HOOK, tmp_path / "pre-push")
    return tmp_path


def give_venv(repository: Path) -> None:
    """Link a working interpreter where the hook expects this checkout's .venv."""
    bin_directory = repository / ".venv" / "bin"
    bin_directory.mkdir(parents=True)
    (bin_directory / "python").symlink_to(shutil.which("python3") or "/usr/bin/python3")


def push(repository: Path, update: str) -> subprocess.CompletedProcess[str]:
    """Run the hook as Git would, with one pre-push update line on stdin."""
    return subprocess.run(
        ["/bin/sh", str(repository / "pre-push"), "origin", "url"],
        cwd=repository,
        input=update,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )


def test_the_hook_is_executable() -> None:
    assert HOOK.stat().st_mode & 0o111


def test_a_push_with_commits_runs_the_checks_and_reports_their_result(tmp_path: Path) -> None:
    repository = repository_with_hook(tmp_path, "raise SystemExit(3)\n")
    give_venv(repository)
    result = push(repository, f"refs/heads/topic {SHA} refs/heads/topic {ZERO}\n")
    assert result.returncode == 3


def test_a_push_with_passing_checks_succeeds(tmp_path: Path) -> None:
    repository = repository_with_hook(tmp_path, "print('checked')\n")
    give_venv(repository)
    result = push(repository, f"refs/heads/topic {SHA} refs/heads/topic {ZERO}\n")
    assert result.returncode == 0
    assert "checked" in result.stdout


def test_a_branch_deletion_skips_the_checks(tmp_path: Path) -> None:
    repository = repository_with_hook(tmp_path, "raise SystemExit(3)\n")
    result = push(repository, f"(delete) {ZERO} refs/heads/topic {SHA}\n")
    assert result.returncode == 0


def test_a_checkout_without_its_own_venv_is_refused(tmp_path: Path) -> None:
    repository = repository_with_hook(tmp_path, "print('checked')\n")
    result = push(repository, f"refs/heads/topic {SHA} refs/heads/topic {ZERO}\n")
    assert result.returncode == 1
    assert "tools/setup_worktree.py" in result.stderr


@pytest.mark.parametrize(
    ("in_root", "in_main", "expected"),
    [(True, True, "root"), (False, True, "main"), (False, False, None)],
)
def test_the_bootstrap_uv_prefers_this_checkout_then_the_main_one(
    tmp_path: Path, in_root: bool, in_main: bool, expected: str | None
) -> None:
    roots = {"root": tmp_path / "root", "main": tmp_path / "main"}
    for name, present in (("root", in_root), ("main", in_main)):
        if present:
            uv = roots[name] / setup_worktree.BOOTSTRAP_UV
            uv.parent.mkdir(parents=True)
            uv.touch()
    found = setup_worktree.find_bootstrap_uv(roots["root"], roots["main"])
    assert found == (None if expected is None else roots[expected] / setup_worktree.BOOTSTRAP_UV)


def test_setup_names_the_guide_when_the_bootstrap_python_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("shutil.which", lambda name: None)
    with pytest.raises(SystemExit) as stopped:
        setup_worktree.bootstrap_uv(ROOT)
    message = str(stopped.value)
    assert "python3.14 was not found" in message
    assert setup_worktree.python_version(ROOT) in message
    assert setup_worktree.INSTALL_GUIDE in message


def test_setup_names_the_guide_when_uv_cannot_find_the_pinned_python(tmp_path: Path) -> None:
    uv = tmp_path / "uv"
    uv.write_text("#!/bin/sh\nexit 2\n", encoding="utf-8")
    uv.chmod(0o755)
    with pytest.raises(SystemExit) as stopped:
        setup_worktree.require_pinned_python(uv, ROOT)
    assert setup_worktree.INSTALL_GUIDE in str(stopped.value)
