"""Reject private, extended, or false first-receipt and staging facts."""

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
import rfc8785


def _plan() -> dict[str, Any]:
    now = datetime.now(UTC)
    ref = {
        "authorityAgentId": str(uuid4()),
        "artifactId": str(uuid4()),
        "sha256": "a" * 64,
        "originalOwnerId": str(uuid4()),
    }
    task = str(uuid4())

    def at(seconds: int) -> str:
        return (now + timedelta(seconds=seconds)).isoformat()

    return {
        "inputs": {
            "originalOwnerId": str(uuid4()),
            "contentId": str(uuid4()),
            "taskId": task,
            "senderAgentId": ref["authorityAgentId"],
            "sourceRef": {
                "ownerAgentId": ref["authorityAgentId"],
                "artifactId": ref["artifactId"],
                "sha256": ref["sha256"],
            },
            "contentSha256": ref["sha256"],
            "classificationSha256": "b" * 64,
            "mediaTypeSha256": "c" * 64,
            "originRefsSha256": hashlib.sha256(rfc8785.dumps([ref])).hexdigest(),
        },
        "collectedAt": at(0),
        "originalDeleteBy": at(300),
        "effectiveDeleteBy": at(200),
        "maximumBytes": 8,
        "taskCompleteBy": at(400),
        "sourceRetentionSha256": "d" * 64,
        "sourceOriginRefs": [ref],
        "sourceIds": [],
        "localPolicyRef": {"name": "policy", "version": "1", "sha256": "e" * 64},
        "localPolicyRevision": 1,
        "retentionPolicyRevision": 1,
        "taskParent": {
            "taskId": task,
            "inputCollectedAt": at(-60),
            "inputDeleteBy": at(600),
            "provenanceSha256": "f" * 64,
            "provenanceDeleteBy": [at(600)],
            "parentCaptured": False,
        },
    }


@pytest.mark.parametrize("invalid", ["private", "extended", "coerced", "source", "task"])
def test_received_plan_rejects_private_data_and_invalid_first_facts(invalid: str) -> None:
    from mycelial.services.recovery_journal import ReceivedCollectionPlan

    plan = _plan()
    ReceivedCollectionPlan.model_validate(plan)
    if invalid == "private":
        plan["sourceOriginRefs"][0]["privateValue"] = "untrusted-private-value"
    elif invalid == "extended":
        plan["effectiveDeleteBy"] = plan["taskCompleteBy"]
    elif invalid == "coerced":
        plan["maximumBytes"] = True
    elif invalid == "source":
        plan["inputs"]["sourceRef"]["sha256"] = "0" * 64
    else:
        plan["taskParent"]["parentCaptured"] = True
    with pytest.raises(ValueError):
        ReceivedCollectionPlan.model_validate(plan)


def test_only_received_staging_can_release_the_unused_part_of_a_reservation() -> None:
    from mycelial.services.recovery_journal import FileStagingCompletionCapsule, FileStagingIntent

    plan = _plan()
    first = datetime.fromisoformat(plan["collectedAt"])
    stage: dict[str, Any] = {
        "contentId": plan["inputs"]["contentId"],
        "stagingId": str(uuid4()),
        "collectionIntentHash": "a" * 64,
        "contentSha256": "b" * 64,
        "metadataSha256": "c" * 64,
        "artifactBindingSha256": "0" * 64,
        "sizeBytes": 8,
        "collectedAt": plan["collectedAt"],
        "startedAt": plan["collectedAt"],
        "dueBy": (first + timedelta(seconds=60)).isoformat(),
        "deleteBy": plan["effectiveDeleteBy"],
        "received": True,
    }
    terminal = {
        "kind": "file_staging_finished",
        "intentHash": "d" * 64,
        "stagingPlan": stage,
        "outcome": "available",
        "outcomeObservedAt": plan["collectedAt"],
        "finishedAt": plan["collectedAt"],
        "effectiveDueBy": stage["dueBy"],
        "effectiveDeleteBy": stage["deleteBy"],
        "namespaceRemoved": False,
        "releasedBytes": 6,
    }
    parsed = FileStagingCompletionCapsule.model_validate(terminal)
    assert parsed.model_dump() == terminal
    with pytest.raises(ValueError):
        FileStagingCompletionCapsule.model_validate(terminal | {"releasedBytes": 9})
    original = dict(stage)
    del original["received"]
    with pytest.raises(ValueError):
        FileStagingCompletionCapsule.model_validate(terminal | {"stagingPlan": original})
    intent = {
        "transactionId": str(uuid4()),
        "bindingSha256": parsed.transition_binding(),
        "scopes": ["deletion"],
        "entities": [{"family": "registered_content", "id": stage["contentId"]}],
        "stagingPlan": stage,
    }
    assert FileStagingIntent.model_validate(intent).model_dump()["stagingPlan"] == stage
