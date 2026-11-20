"""Keep file floor coverage explicit without changing historical inline-only wire facts."""

from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from mycelial.services.recovery_journal import (
    DerivedSourceBinding,
    FileCollectionPlan,
    OriginalRetentionFloorCapsule,
    validate_derived_parent,
)


def test_only_an_explicit_file_floor_constrains_a_file_parent() -> None:
    now = datetime.now(UTC)
    plan = FileCollectionPlan.model_validate(
        {
            "contentId": str(uuid4()),
            "contentSha256": "a" * 64,
            "classificationSha256": "b" * 64,
            "contentClass": "input",
            "collectedAt": now.isoformat(),
            "originalDeleteBy": (now + timedelta(seconds=600)).isoformat(),
            "effectiveDeleteBy": (now + timedelta(seconds=600)).isoformat(),
            "metadataSha256": "c" * 64,
            "policyRef": {"name": "policy", "version": "1", "sha256": "d" * 64},
            "policyRevision": 1,
            "retentionPolicyRevision": 1,
            "sourceIds": [],
            "sizeBytes": 10,
            "mediaTypeSha256": "e" * 64,
            "contextSha256": "f" * 64,
            "manifestSha256": "1" * 64,
            "artifactBindingSha256": "2" * 64,
        }
    )
    binding = DerivedSourceBinding.model_validate(
        {key: getattr(plan, key) for key in DerivedSourceBinding.model_fields}
    )
    historical = OriginalRetentionFloorCapsule.model_validate(
        {
            "kind": "original_retention_floor",
            "intentHash": "3" * 64,
            "operationId": str(uuid4()),
            "requestBindingSha256": "4" * 64,
            "beforeRetentionRevision": 1,
            "afterRetentionRevision": 2,
            "coveredThroughRetentionRevision": 1,
            "floors": [{"contentClass": "input", "maximumSeconds": 60}],
            "family": "original_collection",
        }
    )
    validate_derived_parent(binding, plan, (historical,))
    captured = OriginalRetentionFloorCapsule.model_validate(
        historical.model_dump() | {"family": "original_and_file_collection"}
    )
    assert captured.transition_binding() != historical.transition_binding()
    with pytest.raises(ValueError, match="journal_derived_parent_extended"):
        validate_derived_parent(binding, plan, (captured,))
    shortened = binding.model_copy(
        update={"effectiveDeleteBy": (now + timedelta(seconds=60)).isoformat()}
    )
    validate_derived_parent(shortened, plan, (captured,))
