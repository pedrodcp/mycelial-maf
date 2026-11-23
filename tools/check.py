"""Run the offline project checks from the frozen development environment."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    """Stop on the first failing check; never resolve or install dependencies."""
    commands = (
        ("-m", "uv", "lock", "--check", "--offline"),
        ("-m", "ruff", "format", "--check", "."),
        ("-m", "ruff", "check", "."),
        ("-m", "mypy"),
        ("tools/check_imports.py",),
        ("docs/contracts/v1/verify_spec.py",),
        ("tools/check_tracker.py",),
        # Unit tests are dominated by fresh-interpreter startup, so spread them
        # across cores. Integration modules stay opt-in and run without -n.
        ("-m", "pytest", "-n", "auto"),
    )
    for command in commands:
        print(f"Checking: python {' '.join(command)}", flush=True)
        result = subprocess.run([sys.executable, *command], cwd=ROOT, timeout=300, check=False)
        if result.returncode:
            return result.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
