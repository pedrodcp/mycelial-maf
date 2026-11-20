"""Keep file staging evidence closed, bounded, and separate from first collection clocks."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest


def _plan(**changes: object) -> dict[str, Any]:
    now = datetime.now(UTC)
    return {
        "contentId": str(uuid4()),
        "stagingId": str(uuid4()),
        "collectionIntentHash": "a" * 64,
        "contentSha256": "b" * 64,
        "metadataSha256": "c" * 64,
        "artifactBindingSha256": "d" * 64,
        "sizeBytes": 10,
        "collectedAt": now.isoformat(),
        "startedAt": now.isoformat(),
        "dueBy": (now + timedelta(seconds=60)).isoformat(),
        "deleteBy": (now + timedelta(seconds=120)).isoformat(),
        **changes,
    }


@pytest.mark.parametrize(
    "changes",
    [
        {"sizeBytes": True},
        {"sizeBytes": -1},
        {"sizeBytes": 2**53},
        {"collectionIntentHash": None},
        {"privateValue": "secret"},
        {"dueBy": "2000-01-01T00:00:00+00:00"},
    ],
)
def test_staging_plan_rejects_private_or_invalid_evidence(changes: dict[str, object]) -> None:
    from mycelial.services.recovery_journal import FileStagingPlan

    with pytest.raises(ValueError):
        FileStagingPlan.model_validate(_plan(**changes))


def test_staging_terminal_cannot_renew_deadlines_or_claim_early_abandonment() -> None:
    from mycelial.services.recovery_journal import FileStagingCompletionCapsule

    plan = _plan()
    terminal: dict[str, Any] = {
        "kind": "file_staging_finished",
        "intentHash": "0" * 64,
        "stagingPlan": plan,
        "outcome": "failed",
        "outcomeObservedAt": plan["startedAt"],
        "finishedAt": plan["startedAt"],
        "effectiveDueBy": plan["dueBy"],
        "effectiveDeleteBy": plan["deleteBy"],
        "namespaceRemoved": True,
        "releasedBytes": plan["sizeBytes"],
    }
    FileStagingCompletionCapsule.model_validate(terminal)
    with pytest.raises(ValueError):
        FileStagingCompletionCapsule.model_validate(terminal | {"outcome": "abandoned"})
    with pytest.raises(ValueError):
        FileStagingCompletionCapsule.model_validate(terminal | {"effectiveDueBy": plan["deleteBy"]})
    with pytest.raises(ValueError):
        FileStagingCompletionCapsule.model_validate(terminal | {"namespaceRemoved": False})


def test_available_staging_cannot_claim_removed_bytes_or_change_its_plan() -> None:
    from mycelial.services.recovery_journal import FileStagingCompletionCapsule

    plan = _plan()
    terminal = FileStagingCompletionCapsule.model_validate(
        {
            "kind": "file_staging_finished",
            "intentHash": "0" * 64,
            "stagingPlan": plan,
            "outcome": "available",
            "outcomeObservedAt": plan["startedAt"],
            "finishedAt": plan["startedAt"],
            "effectiveDueBy": plan["dueBy"],
            "effectiveDeleteBy": plan["deleteBy"],
            "namespaceRemoved": False,
            "releasedBytes": 0,
        }
    )
    with pytest.raises(ValueError):
        FileStagingCompletionCapsule.model_validate(terminal.model_dump() | {"releasedBytes": 10})
    other = FileStagingCompletionCapsule.model_validate(
        terminal.model_dump() | {"stagingPlan": plan | {"stagingId": str(uuid4())}}
    )
    assert terminal.transition_binding() != other.transition_binding()
