"""Record the published operations that a real-service session uses, when asked."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from tools.operation_coverage import OperationRecorder

_recorder = pytest.StashKey[OperationRecorder]()


def pytest_configure(config: pytest.Config) -> None:
    """Start only with a named output file, so normal test runs are not changed."""
    if os.environ.get("MYCELIAL_OPERATION_RECORD"):
        config.stash[_recorder] = OperationRecorder()
        config.stash[_recorder].start()


def pytest_unconfigure(config: pytest.Config) -> None:
    """Write the names and statuses, also after a failed test."""
    recorder = config.stash.get(_recorder, None)
    if recorder is not None:
        recorder.stop()
        Path(os.environ["MYCELIAL_OPERATION_RECORD"]).write_text(
            json.dumps(sorted(recorder.answers))
        )
