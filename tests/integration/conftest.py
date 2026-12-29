"""Record the published surface that a real-service session uses, when asked."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from tools.operation_coverage import OperationRecorder
from tools.surface_coverage import SurfaceRecorder

_operations = pytest.StashKey[OperationRecorder]()
_surface = pytest.StashKey[SurfaceRecorder]()


def pytest_configure(config: pytest.Config) -> None:
    """Start only with a named output file, so normal test runs are not changed."""
    if os.environ.get("MYCELIAL_OPERATION_RECORD"):
        config.stash[_operations] = OperationRecorder()
        config.stash[_operations].start()
    if os.environ.get("MYCELIAL_SURFACE_RECORD"):
        config.stash[_surface] = SurfaceRecorder()
        config.stash[_surface].start()


def pytest_unconfigure(config: pytest.Config) -> None:
    """Write the names and results, also after a failed test."""
    operations = config.stash.get(_operations, None)
    if operations is not None:
        operations.stop()
        Path(os.environ["MYCELIAL_OPERATION_RECORD"]).write_text(
            json.dumps(sorted(operations.answers))
        )
    surface = config.stash.get(_surface, None)
    if surface is not None:
        surface.stop()
        Path(os.environ["MYCELIAL_SURFACE_RECORD"]).write_text(json.dumps(sorted(surface.uses)))
