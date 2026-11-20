"""Compare one exact disclosure offer under controlled disposable-source CPU pressure.

Run with ``-c pyproject.toml`` from the installed source directory in the local
Linux VM. Set ``MYCELIAL_EXPECT_PRESSURE_FAILURE=1`` only for the historical
comparison. CPU pressure is a diagnostic input, not a supported-host gate.
Only this test's disposable source container changes its CPU limit.
"""

from __future__ import annotations

import json
import os
import time
from typing import Any

import pytest

from mycelial.services.settings import ServiceFault
from tests.integration.test_work_postgres import WorkEnvironment, request_with_disclosure
from tests.integration.test_work_retention_postgres import (
    allocation_case,
    authority_environment,
    disclosure_environment,
    work_environment,
)

__all__ = [
    "allocation_case",
    "authority_environment",
    "disclosure_environment",
    "work_environment",
]


@pytest.mark.parametrize("work_environment", [60], indirect=True)
def test_disclosure_deadline_pressure(
    work_environment: WorkEnvironment, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep one offer and receipt identity across normal, constrained, and resumed use."""
    environment = work_environment
    fixture = environment.disclosure.case[0].fixture
    source = environment.disclosure.case[0].service_container
    original_offer = environment.preflight.offer
    require_failure = os.environ.get("MYCELIAL_EXPECT_PRESSURE_FAILURE") == "1"
    observations: list[dict[str, Any]] = []

    def measured(value: dict[str, Any], phase: str) -> dict[str, Any]:
        started = time.monotonic()
        code = "accepted"
        try:
            return original_offer(value)
        except ServiceFault as fault:
            code = fault.code
            raise
        finally:
            observations.append(
                {"phase": phase, "code": code, "seconds": round(time.monotonic() - started, 3)}
            )

    def offer(value: dict[str, Any]) -> dict[str, Any]:
        first = measured(value, "normal")
        assert measured(value, "warm") == first
        fixture.docker("update", "--cpus", "0.25", source)
        failed = False
        try:
            for _ in range(3):
                try:
                    assert measured(value, "constrained") == first
                except ServiceFault:
                    failed = True
                    break
            if require_failure:
                assert failed
        finally:
            fixture.docker(
                "update", "--cpus", os.environ.get("MYCELIAL_FIXTURE_AGENT_CPUS", "1"), source
            )
            print(json.dumps({"disclosureDeadlineProbe": observations}), flush=True)
        assert measured(value, "restored") == first
        return first

    monkeypatch.setattr(environment.preflight, "offer", offer)
    request_with_disclosure(environment, accept_seconds=60, complete_seconds=180)
