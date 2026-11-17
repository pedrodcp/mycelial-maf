"""Temporary real-API feedback loop for expiry-tracer admission, never qualification."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest

from tests.integration.test_recovery_provider_acceptance_postgres import published_decision
from tests.integration.test_recovery_worker_return_postgres import (
    allocation_case as allocation_case,
)
from tests.integration.test_recovery_worker_return_postgres import (
    authority_environment as authority_environment,
)
from tests.integration.test_recovery_worker_return_postgres import (
    disclosure_environment as disclosure_environment,
)
from tests.integration.test_recovery_worker_return_postgres import (
    work_environment as work_environment,
)
from tests.integration.test_work_postgres import WorkEnvironment, request_with_disclosure
from tests.integration.test_workers_postgres import install_worker


@pytest.mark.acceptance("A01", "A52", "A55", "A77", "A82")
@pytest.mark.parametrize(
    "work_environment",
    [
        {
            "acceptance": 60,
            "candidates": 3,
            "capture_provider": True,
            "capture_provider_worker": True,
        }
    ],
    indirect=True,
)
def test_actual_short_reference_and_warm_short_admission(work_environment: WorkEnvironment) -> None:
    """Compare genuine initial windows and expose a declined short request."""
    e = work_environment
    _, registration = install_worker(e, "echo")
    e.policies.change("custom_handler", registration["handlerRef"], 0, command_id=uuid4())
    observed = []
    for label, accept, inputs, complete in [
        ("cold-short", 15, 20, 30),
        ("reference", 60, 60, 180),
        ("warm-short", 15, 20, 30),
    ]:
        started = time.monotonic()
        message, permission = request_with_disclosure(
            e, accept_seconds=accept, input_seconds=inputs, complete_seconds=complete
        )
        e.client.deliver(message, disclosure_receipt=permission)
        decision = published_decision(e, UUID(message["payload"]["requestId"]))
        value = {
            "label": label,
            "decision": decision["decision"],
            "decline": decision.get("decline"),
            "elapsedSeconds": round(time.monotonic() - started, 3),
            "remainingAcceptSeconds": round(
                (
                    datetime.fromisoformat(message["payload"]["acceptBy"]) - datetime.now(UTC)
                ).total_seconds(),
                3,
            ),
        }
        print("[DEBUG-31-return-admission] " + json.dumps(value), flush=True)
        observed.append(value)
    assert all(value["decision"] == "accepted" for value in observed), observed  # noqa: S101
