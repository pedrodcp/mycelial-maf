"""Validate closed transitive plans and preserve historical direct-plan wire facts."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from mycelial.services.recovery_journal import DerivedCollectionPlanRequest


def _request() -> dict[str, Any]:
    now = datetime.now(UTC)
    source, content, owner, authority = (str(uuid4()) for _ in range(4))
    parent = {
        "contentId": source,
        "contentSha256": "a" * 64,
        "metadataSha256": "b" * 64,
        "collectedAt": (now - timedelta(seconds=10)).isoformat(),
        "originalDeleteBy": (now + timedelta(seconds=600)).isoformat(),
        "effectiveDeleteBy": (now + timedelta(seconds=300)).isoformat(),
    }
    inputs = {
        "originalOwnerId": owner,
        "contentId": content,
        "contentSha256": "c" * 64,
        "classificationSha256": "d" * 64,
        "contentClass": "result",
        "allowMinimalControl": False,
        "requiredDeleteBy": parent["originalDeleteBy"],
        "sourceIds": [source],
    }
    return {
        "transactionId": str(uuid4()),
        "inputs": inputs,
        "proposal": {
            **{
                key: inputs[key]
                for key in ("contentId", "contentSha256", "classificationSha256", "contentClass")
            },
            "metadataSha256": "e" * 64,
            "collectedAt": now.isoformat(),
            "originalDeleteBy": parent["effectiveDeleteBy"],
            "effectiveDeleteBy": parent["effectiveDeleteBy"],
            "policyRef": {"name": "policy", "version": "1", "sha256": "f" * 64},
            "policyRevision": 1,
            "retentionPolicyRevision": 1,
            "sourceIds": [source],
            "sourceBindings": [parent],
            "directSourceIds": [source],
            "originRefs": [
                {
                    "authorityAgentId": authority,
                    "artifactId": source,
                    "sha256": parent["contentSha256"],
                    "originalOwnerId": owner,
                }
            ],
        },
    }


def test_new_plan_roundtrip_retains_direct_sources_and_closed_origin_references() -> None:
    request = _request()
    parsed = DerivedCollectionPlanRequest.model_validate(request)
    assert parsed.model_dump() == request
    assert DerivedCollectionPlanRequest.model_validate(parsed.model_dump()) == parsed
    historical = _request()
    del historical["proposal"]["directSourceIds"]
    del historical["proposal"]["originRefs"]
    assert DerivedCollectionPlanRequest.model_validate(historical).model_dump() == historical


@pytest.mark.parametrize("invalid", ["duplicate", "unknown", "private", "origin_duplicate"])
def test_transitive_plan_rejects_ambiguous_sources_or_private_fields(invalid: str) -> None:
    request = _request()
    plan = request["proposal"]
    if invalid == "duplicate":
        plan["directSourceIds"] *= 2
    elif invalid == "unknown":
        plan["directSourceIds"] = [str(uuid4())]
    elif invalid == "private":
        plan["originRefs"][0]["privateValue"] = "untrusted-private-value"
    else:
        plan["originRefs"] *= 2
    with pytest.raises(ValueError):
        DerivedCollectionPlanRequest.model_validate(request)
