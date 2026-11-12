"""Validate exact single-use approval records without treating them as credentials."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from mycelial.policy import bounded_model
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault


def validate_binding(value: dict[str, Any]) -> dict[str, Any]:
    """Require exact local context identity and a non-widening authority deadline."""
    binding = bounded_model(value)
    validate_record("ApprovalBinding", binding)
    context = binding["context"]
    if context["kind"] == "configuration":
        # Configuration consent is separate from work execution and names the
        # original authority and exact network recipient without a fictitious task.
        if (
            binding["operationKind"] not in {"configuration.publish", "configuration.backup"}
            or context["authorityAgentId"] != binding["agentId"]
            or binding["recipientRef"] != "network:" + context["networkId"]
            or binding["dataSha256"] != context["configurationRef"]["sha256"]
            or (binding["operationKind"] == "configuration.backup") != ("backupId" in context)
        ):
            raise ServiceFault("invalid_request", 400)
    elif binding["operationKind"] in {"configuration.publish", "configuration.backup"}:
        raise ServiceFault("invalid_request", 400)
    local = context.get("taskRef", context.get("goalRef", context.get("rootGoalRef")))
    # Original disclosure and a provider's decision about a foreign request are
    # legitimate owner operations. Neither exception grants foreign execution.
    remote_context_allowed = binding["operationKind"] == "share.input" or (
        binding["operationKind"] == "work.accept" and context["kind"] == "request"
    )
    if local is not None and local["agentId"] != binding["agentId"] and not remote_context_allowed:
        raise ServiceFault("invalid_request", 400)
    if context["kind"] == "task" and datetime.fromisoformat(
        binding["authorityEndsAt"]
    ) > datetime.fromisoformat(context["completeBy"]):
        raise ServiceFault("invalid_request", 400)
    return binding


def validate_approval(value: dict[str, Any]) -> dict[str, Any]:
    """Reject inconsistent lifecycle/time bindings even when JSON shape is valid."""
    record = bounded_model(value)
    validate_record("ApprovalRecord", record)
    binding = validate_binding(record["binding"])
    if type(record["revision"]) is not int:
        raise ServiceFault("invalid_request", 400)
    created = datetime.fromisoformat(record["createdAt"])
    updated = datetime.fromisoformat(record["updatedAt"])
    if updated < created or any(
        not created <= datetime.fromisoformat(record[field]) <= updated
        for field in ("grantedAt", "consumedAt", "revokedAt")
        if field in record
    ):
        raise ServiceFault("invalid_request", 400)
    expires = datetime.fromisoformat(record.get("expiresAt", binding["authorityEndsAt"]))
    if expires > datetime.fromisoformat(binding["authorityEndsAt"]):
        raise ServiceFault("invalid_request", 400)
    if "grantedAt" in record:
        granted = datetime.fromisoformat(record["grantedAt"])
        if not created <= granted < expires:
            raise ServiceFault("invalid_request", 400)
    if record["state"] == "consumed":
        if (
            not datetime.fromisoformat(record["grantedAt"])
            <= datetime.fromisoformat(record["consumedAt"])
            < expires
            or record["actionIntentId"] != binding["actionId"]
        ):
            raise ServiceFault("invalid_request", 400)
    return record
