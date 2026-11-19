"""Run the synthetic incident/inventory probes through their public CLI."""

import json
import subprocess
import sys

import pytest

pytestmark = pytest.mark.acceptance("A10", "A83")


def test_synthetic_probes_require_approval_and_refuse_a_stale_reservation() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "examples.reference_apps.probes"],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)
    assert report["incident"]["initialReady"] == ["gather"]
    assert report["incident"]["afterEvidence"] == ["mitigate"]
    assert report["incident"]["disruptiveAction"] == "require_approval"
    assert report["inventory"]["reserved"]["version"] == 2
    assert report["inventory"]["staleAttempt"] == "version_conflict"
    assert report["inventory"]["sameCommand"] == report["inventory"]["reserved"]
    assert report["inventory"]["changedCommand"] == "command_conflict"
    assert report["inventory"]["available"] == 2
