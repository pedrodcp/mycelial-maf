"""Shared fixtures that keep wall-clock product limits out of unrelated assertions."""

from __future__ import annotations

import pytest

# Long enough that scheduler delay under `pytest -n auto` cannot exhaust it, and
# still inside the 30-60 s completeBy windows the decision tests set.
GENEROUS_DECISION_SECONDS = 20


@pytest.fixture
def generous_decision_budget(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Lift the 1-2 s post-ready decision budget for tests that check outputs.

    Each decision run starts fresh interpreters. Under parallel test load the
    worker can take more than 1 s between its ready frame and exit, so the real
    budget fails tests that only check typed outputs (``deadline_elapsed``).
    The patched value reaches the supervisor through the job's
    ``decisionSeconds``. Tests marked ``real_decision_budget`` keep the product
    bound and verify it.
    """
    if request.node.get_closest_marker("real_decision_budget") is None:
        monkeypatch.setattr(
            "mycelial.decisions.decision_seconds", lambda role: GENEROUS_DECISION_SECONDS
        )
