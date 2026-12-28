"""Prepare this checkout or worktree for running the project checks.

Run it with any Python 3 from the checkout root, in a fresh worktree and again
after editing package source:

    python3 tools/setup_worktree.py

It syncs this checkout's own ``.venv`` from the frozen lock, reinstalls the
non-editable ``mycelial-maf`` package from this checkout's source, and points
Git at ``tools/hooks`` so ``git push`` runs ``tools/check.py``. A ``.venv``
borrowed from another checkout holds that checkout's installed package, so its
results do not describe this one.

The bootstrap uv is reused from this checkout or the main checkout when present;
otherwise it is installed from hash-pinned artifacts as the toolchain guide
describes. Nothing is fetched outside the locked package indexes.
"""

from __future__ import annotations

import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP_UV = Path(".runtime/bootstrap/bin/uv")
BOOTSTRAP_PYTHON = "python3.14"
INSTALL_GUIDE = "docs/toolchain/README.md, section 'Install Python'"


def run(*command: str | Path) -> str:
    """Run one fixed command in the checkout root and stop on failure."""
    print("Running:", " ".join(str(part) for part in command), flush=True)
    result = subprocess.run(  # noqa: S603 - fixed tool paths and arguments
        [str(part) for part in command], cwd=ROOT, check=True, capture_output=True, text=True
    )
    return result.stdout.strip()


def main_checkout(root: Path) -> Path:
    """Return the main checkout that owns this worktree's shared Git directory."""
    common = run("git", "rev-parse", "--path-format=absolute", "--git-common-dir")
    return Path(common).parent if common else root


def find_bootstrap_uv(root: Path, main: Path) -> Path | None:
    """Prefer this checkout's bootstrap uv, then the main checkout's."""
    for base in (root, main):
        candidate = base / BOOTSTRAP_UV
        if candidate.is_file():
            return candidate
    return None


def python_version(root: Path) -> str:
    """Return the exact Python version that this project pins."""
    return (root / ".python-version").read_text(encoding="utf-8").strip()


def require_bootstrap_python(root: Path) -> None:
    """Stop with the next step when the bootstrap interpreter is not on PATH."""
    if shutil.which(BOOTSTRAP_PYTHON) is None:
        raise SystemExit(
            f"{BOOTSTRAP_PYTHON} was not found on PATH. "
            f"Install Python {python_version(root)} first: see {INSTALL_GUIDE}."
        )


def require_pinned_python(uv: Path, root: Path) -> None:
    """Stop with the next step when uv cannot find the exact pinned interpreter."""
    version = python_version(root)
    try:
        run(uv, "python", "find", "--no-python-downloads", version)
    except subprocess.CalledProcessError:
        raise SystemExit(
            f"Python {version} was not found. Install it first: see {INSTALL_GUIDE}."
        ) from None


def bootstrap_uv(root: Path) -> Path:
    """Install uv into this checkout from its hash-pinned bootstrap requirements."""
    require_bootstrap_python(root)
    bootstrap = root / ".runtime" / "bootstrap"
    run(BOOTSTRAP_PYTHON, "-m", "venv", bootstrap)
    run(
        bootstrap / "bin" / "python",
        "-m",
        "pip",
        "install",
        "--index-url",
        "https://pypi.org/simple",
        "--require-hashes",
        "-r",
        "tools/bootstrap-requirements.txt",
    )
    return root / BOOTSTRAP_UV


def main() -> int:
    """Sync the frozen environment, reinstall this source and enable the hook."""
    uv = find_bootstrap_uv(ROOT, main_checkout(ROOT)) or bootstrap_uv(ROOT)
    require_pinned_python(uv, ROOT)
    run(uv, "sync", "--frozen", "--all-groups", "--no-install-project", "--no-build")
    run(
        uv,
        "sync",
        "--frozen",
        "--all-groups",
        "--no-editable",
        "--no-build-isolation",
        "--reinstall-package",
        "mycelial-maf",
    )
    # core.hooksPath is shared by every worktree of this clone; the relative
    # path resolves inside whichever worktree runs the hook.
    run("git", "config", "core.hooksPath", "tools/hooks")
    print("Ready: .venv/bin/python tools/check.py runs the checks; git push runs them too.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except subprocess.CalledProcessError as error:
        print(error.stderr or error.stdout or str(error), file=sys.stderr)
        raise SystemExit(error.returncode) from None
