"""Keep first collection facts independent of mutable restrictive SQL bounds."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from mycelial.services.recovery_deletion import DeletionCapture
from mycelial.services.recovery_journal import OriginalCollectionPlan, TaskDerivationPlan
from mycelial.services.settings import ServiceFault


def test_removal_retains_first_clocks_after_a_restrictive_floor() -> None:
    collected = datetime.now(UTC) - timedelta(minutes=10)
    plan = OriginalCollectionPlan.model_validate(
        {
            "contentId": str(uuid4()),
            "contentSha256": "a" * 64,
            "classificationSha256": "b" * 64,
            "contentClass": "input",
            "collectedAt": collected.isoformat().replace("+00:00", "Z"),
            "originalDeleteBy": (collected + timedelta(hours=1)).isoformat(),
            "effectiveDeleteBy": (collected + timedelta(minutes=30)).isoformat(),
            "metadataSha256": "c" * 64,
            "policyRef": {"name": "policy", "version": "1", "sha256": "d" * 64},
            "policyRevision": 1,
            "retentionPolicyRevision": 1,
            "sourceIds": [],
        }
    )
    shortened = collected + timedelta(minutes=5)
    row = {
        "content_id": UUID(plan.contentId),
        "content_sha256": plan.contentSha256,
        "metadata_sha256": plan.metadataSha256,
        "content_class": "input",
        "collected_at": collected,
        "delete_by": shortened,
        "effective_delete_by": shortened,
        "source_ids": [],
    }
    observed = DeletionCapture._obligation(row, plan)
    assert observed.collectedAt == plan.collectedAt
    assert observed.originalDeleteBy == plan.originalDeleteBy
    assert datetime.fromisoformat(observed.effectiveDeleteBy) == shortened
    for changed in (
        row | {"metadata_sha256": "e" * 64},
        row | {"effective_delete_by": collected + timedelta(hours=2)},
    ):
        with pytest.raises(ServiceFault) as refused:
            DeletionCapture._obligation(changed, plan)
        assert refused.value.code == "journal_capture_pending"
    observed_source = uuid4()
    task_bound = collected + timedelta(hours=2)
    task = TaskDerivationPlan.model_validate(
        plan.model_dump()
        | {
            "sourceBindings": [],
            "taskParent": {
                "taskId": str(uuid4()),
                "inputCollectedAt": (collected - timedelta(seconds=1)).isoformat(),
                "inputDeleteBy": task_bound.isoformat(),
                "provenanceSha256": "f" * 64,
                "provenanceDeleteBy": [task_bound.isoformat()],
                "parentCaptured": False,
            },
        }
    )
    task_removal = DeletionCapture._obligation(row | {"source_ids": [observed_source]}, task)
    assert task_removal.sourceIds == [str(observed_source)]
    assert task_removal.originalDeleteBy == task.originalDeleteBy
