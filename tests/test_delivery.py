"""Verify the public delivery contract without granting execution from a receipt."""

from __future__ import annotations

import hashlib
from typing import Any
from uuid import uuid4

import pytest
import rfc8785

from mycelial.services.delivery import event_submission
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A04", "A13", "A21", "A59", "A70", "A78", "A80")


def test_event_identity_is_bounded_and_canonical_without_refreshing_source_time() -> None:
    body: dict[str, Any] = {
        "sourceId": "warehouse",
        "eventId": "upstream-42",
        "typeRef": {"name": "changed", "version": "1"},
        "occurredAt": "2026-01-01T00:00:00Z",
        "payload": {"b": 2, "a": 1},
    }
    event = event_submission(rfc8785.dumps(body))
    assert event.body == body
    assert event.sha256 == hashlib.sha256(rfc8785.dumps(body)).hexdigest()
    assert event.source_id == "warehouse"
    assert event.event_id == "upstream-42"
    for field in ("sourceId", "eventId"):
        with pytest.raises(ServiceFault):
            event_submission(rfc8785.dumps({**body, field: "x" * 257}))
    with pytest.raises(ServiceFault):
        event_submission(rfc8785.dumps({**body, "principalId": str(uuid4())}))


def test_publisher_payload_schema_is_local_and_bounded() -> None:
    from mycelial.services.event_validation import validate_event_payload

    validate_event_payload({"type": "integer", "minimum": 0}, 3)
    with pytest.raises(ServiceFault):
        validate_event_payload({"type": "integer", "minimum": 0}, -1)
    with pytest.raises(ServiceFault):
        validate_event_payload({"$ref": "https://untrusted.test/schema"}, {})
