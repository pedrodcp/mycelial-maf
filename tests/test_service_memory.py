"""Keep tools that a running service never uses out of its memory."""

from __future__ import annotations

import subprocess
import sys


def test_the_service_command_does_not_load_the_migration_tool() -> None:
    code = "import sys, mycelial.cli; print('alembic' in sys.modules)"
    answer = subprocess.run(  # noqa: S603
        [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True, timeout=60
    )
    assert answer.stdout.strip() == "False"
