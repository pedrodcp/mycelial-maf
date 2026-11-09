"""Validate limits and derive tighter constraints without rewriting committed work."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from importlib.resources import files
from typing import Any, cast

from mycelial.policy import bounded_model
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault

# These are host/identity/ingress enforcement settings, not delegable allowances.
# Until operator reconfiguration supports them, activation cannot silently claim
# a different physical reservation, proof window, parser or rate limit.
LOCAL_FIELDS = frozenset(
    {
        "decisionWorkerCpu",
        "decisionWorkerMemoryMiB",
        "decisionWorkerProcesses",
        "accessTokenSeconds",
        "proofMaxAgeSeconds",
        "clockLeewaySeconds",
        "jwksMaxAgeSeconds",
        "jwksRefreshSeconds",
        "membershipPollSeconds",
        "controlJsonBytes",
        "metadataBytes",
        "schemaBytes",
        "eventBytes",
        "jsonDepth",
        "principalCallsPerSecond",
        "principalBurst",
        "serviceCallsPerSecond",
        "serviceBurst",
        "controlOperationReserve",
    }
)


def reference_limits() -> dict[str, Any]:
    """Return a fresh approved profile, never a shared mutable authority object."""
    return cast(
        dict[str, Any], json.loads(files("mycelial").joinpath("reference-limits.json").read_text())
    )


def validate_limits(profile: dict[str, Any]) -> dict[str, Any]:
    """Reject coercion and contradictory timing, parser, capacity and proof bounds."""
    body = bounded_model(profile)
    validate_record("LimitsProfile", body)
    numeric = set(body) - {"name", "version", "lastUpdatedAt"}
    if any(type(body[name]) is not int for name in numeric):
        raise ServiceFault("invalid_request", 400)
    if (
        body["priorityDefault"] > body["priorityCeiling"]
        or body["runningTaskLimit"] > body["pendingTaskLimit"]
        or not body["acceptanceSeconds"]
        <= body["inputDeliverySeconds"]
        <= body["completionSeconds"]
        or body["replayRetentionSeconds"]
        < body["proofMaxAgeSeconds"] + 2 * body["clockLeewaySeconds"]
        or body["jwksRefreshSeconds"] > body["jwksMaxAgeSeconds"]
        or body["retryBaseSeconds"] > body["retryCapSeconds"]
        or any(
            body[name] > body["controlJsonBytes"]
            for name in ("metadataBytes", "schemaBytes", "eventBytes")
        )
    ):
        raise ServiceFault("invalid_request", 400)
    return body


def effective_limits(
    local: dict[str, Any], inherited: Sequence[Mapping[str, int]] = ()
) -> dict[str, Any]:
    """Combine field-specific constraints; never mutate usage, deadlines or reservations.

    Local physical/identity constraints cannot be widened or borrowed from peers.
    Replay retention is a minimum and tightens upward. Other delegable numeric
    fields are maxima and tighten downward. Priority belongs to the local owner.
    Callers retain original accepted context separately and pass its fixed bounds.
    """
    result = validate_limits(local)
    for parent in inherited:
        for name, value in parent.items():
            if name not in result or type(value) is not int:
                raise ServiceFault("invalid_request", 400)
            if name in LOCAL_FIELDS or name in {
                "priorityDefault",
                "priorityCeiling",
                "priorityAgeSeconds",
            }:
                continue
            result[name] = (
                max(result[name], value)
                if name == "replayRetentionSeconds"
                else min(result[name], value)
            )
    return validate_limits(result)


def permits_admission(
    profile: dict[str, Any], field: str, committed: int, additional: int = 1
) -> bool:
    """Lower desired capacity drains existing places; it never erases reservations."""
    body = validate_limits(profile)
    if field not in {
        "rootOutstandingLimit",
        "pursuedGoalLimit",
        "pendingTaskLimit",
        "runningTaskLimit",
        "decisionWorkerLimit",
        "goalRequestUnits",
        "goalRevisionUnits",
    }:
        raise ServiceFault("invalid_request", 400)
    if type(committed) is not int or type(additional) is not int or committed < 0 or additional < 1:
        raise ServiceFault("invalid_request", 400)
    return bool(committed + additional <= body[field])
