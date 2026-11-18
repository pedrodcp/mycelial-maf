"""Received-artifact identities and input binding, independent of storage."""

from __future__ import annotations

from typing import Any
from uuid import UUID, uuid4

import pytest

from mycelial.services.received_artifacts import _artifact_refs, received_artifact_id
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A19")

AGENT = str(uuid4())


def source(**changes: str) -> dict[str, str]:
    return {"ownerAgentId": str(uuid4()), "artifactId": str(uuid4()), "sha256": "a" * 64} | changes


def test_identity_is_stable_per_task_and_source_but_ignores_the_digest() -> None:
    task, ref = uuid4(), source()
    identity = received_artifact_id(AGENT, task, ref)
    assert identity.version == 4
    assert received_artifact_id(AGENT, task, {**ref, "sha256": "b" * 64}) == identity
    assert received_artifact_id(AGENT, uuid4(), ref) != identity
    assert received_artifact_id(str(uuid4()), task, ref) != identity
    assert received_artifact_id(AGENT, task, {**ref, "artifactId": str(uuid4())}) != identity


def test_identity_cannot_be_chosen_as_the_source_identifier() -> None:
    task, ref = uuid4(), source()
    assert received_artifact_id(AGENT, task, ref) != UUID(ref["artifactId"])


def test_input_walk_finds_nested_digest_pinned_references_only() -> None:
    pinned, unpinned = source(), {"ownerAgentId": str(uuid4()), "artifactId": str(uuid4())}
    value: Any = {"steps": [{"artifactRef": pinned}, {"other": unpinned}], "note": "text"}
    assert list(_artifact_refs(value)) == [pinned]
    malformed = {**pinned, "sha256": "not-a-digest"}
    assert list(_artifact_refs({"artifactRef": malformed})) == []


def test_input_walk_is_bounded() -> None:
    deep: Any = source()
    for _ in range(40):
        deep = [deep]
    with pytest.raises(ServiceFault, match="received_input_unbound"):
        list(_artifact_refs(deep))
    with pytest.raises(ServiceFault, match="received_input_unbound"):
        list(_artifact_refs(list(range(5000))))
