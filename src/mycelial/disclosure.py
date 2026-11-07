"""Validate bounded disclosure records without turning received records into authority."""

from __future__ import annotations

import hashlib
from datetime import datetime
from typing import Any

import rfc8785

from mycelial.policy import bounded_model
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault


def disclosure_digest(request: dict[str, Any]) -> str:
    """Fingerprint every action, origin, context, purpose and retention binding field."""
    return hashlib.sha256(rfc8785.dumps(request)).hexdigest()


def validate_disclosure(value: dict[str, Any]) -> dict[str, Any]:
    """Reject substituted identities, coerced revisions and widened/late authority."""
    record = bounded_model(value)
    validate_record("DisclosureRecord", record)
    request = record["request"]
    created = datetime.fromisoformat(record["createdAt"])
    expires = datetime.fromisoformat(record["expiresAt"])
    ends = min(datetime.fromisoformat(request[field]) for field in ("completeBy", "deleteBy"))
    context = request["context"]
    if context["kind"] == "task":
        ends = min(ends, datetime.fromisoformat(context["completeBy"]))
    if (
        type(record["revision"]) is not int
        or record["requestSha256"] != disclosure_digest(request)
        or not created < expires <= ends
    ):
        raise ServiceFault("invalid_request", 400)
    if record["claimState"] == "claimed" and (
        record["claimedByAgentId"] != request["recipientAgentId"]
        or not created <= datetime.fromisoformat(record["claimedAt"]) < expires
    ):
        raise ServiceFault("invalid_request", 400)
    if record["claimState"] == "unclaimed" and any(
        field in record for field in ("claimedAt", "claimedByAgentId")
    ):
        raise ServiceFault("invalid_request", 400)
    return record
