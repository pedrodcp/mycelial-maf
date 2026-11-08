"""Share the fixed permission families of versioned peer work messages."""

from __future__ import annotations

import hashlib
from types import MappingProxyType
from typing import Any

import rfc8785

from mycelial.policy import bounded_model
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault

MESSAGE_SCOPES = MappingProxyType(
    {
        "work.request": "peer:work:request",
        "work.withdraw": "peer:work:request",
        "request.decision": "peer:task:report",
        "task.cancel": "peer:task:cancel",
        "task.input": "peer:task:input",
        "task.report": "peer:task:report",
    }
)


def allocation_binding(message: dict[str, Any]) -> dict[str, Any]:
    """Commit actual stable request intent without its circular future unit reference.

    Callers may supply a draft before allocating a unit. The provider recomputes
    this binding from the complete received message and claims it online; this
    helper grants no allowance, data access or acceptance authority.
    """
    body = bounded_model(message)
    try:
        if body["kind"] != "work.request" or body["protocolVersion"] != "1":
            raise ServiceFault("invalid_request", 400)
        request = dict(body["payload"])
        request.pop("requestUnitRef", None)
        intent = {
            "protocolVersion": body["protocolVersion"],
            "networkId": body["networkId"],
            "requesterAgentId": body["senderAgentId"],
            "recipientAgentId": body["recipientAgentId"],
            "request": request,
        }
        binding = {
            key: request[key]
            for key in (
                "rootGoalRef",
                "requestId",
                "operationId",
                "capabilityRef",
                "acceptBy",
                "completeBy",
            )
        }
        binding.update(
            networkId=body["networkId"],
            requesterAgentId=body["senderAgentId"],
            recipientAgentId=body["recipientAgentId"],
            scope="accepted_task" if "parentTaskRef" in request else "goal_plan",
            intentSha256=hashlib.sha256(rfc8785.dumps(intent)).hexdigest(),
        )
        for key in ("parentTaskRef", "inputDueBy"):
            if key in request:
                binding[key] = request[key]
        validate_record("AllocationBinding", binding)
        return binding
    except KeyError, TypeError, ValueError:
        raise ServiceFault("invalid_request", 400) from None


def disclosure_content(message: dict[str, Any]) -> dict[str, Any]:
    """Identify all application content independently of transport and allocation IDs."""
    request = message["payload"]
    if message["kind"] == "work.request":
        return {
            "decisionMetadata": request["decisionMetadata"],
            "inputDelivery": request["inputDelivery"],
            "constraints": request.get("constraints", {}),
        }
    if message["kind"] == "task.input":
        return dict(request["delivery"])
    raise ServiceFault("invalid_request", 400)


def request_context(request: dict[str, Any]) -> dict[str, Any]:
    """Bind initial disclosure to the exact request/operation/root, not an asserted task."""
    return {
        "kind": "request",
        **{key: request[key] for key in ("rootGoalRef", "requestId", "operationId")},
    }


def work_terms(request: dict[str, Any]) -> dict[str, Any]:
    """Pin the complete agreed request separately from actual input and worker outcomes."""
    terms = {
        key: request[key]
        for key in (
            "requestId",
            "operationId",
            "rootGoalRef",
            "capabilityRef",
            "acceptBy",
            "completeBy",
            "requestUnitRef",
        )
    }
    for key in ("parentTaskRef", "inputDueBy"):
        if key in request:
            terms[key] = request[key]
    delivery = request["inputDelivery"]
    terms.update(
        inputMode=delivery["mode"],
        inputRequired=delivery.get("inputRequired", True),
        requestSha256=hashlib.sha256(rfc8785.dumps(request)).hexdigest(),
    )
    validate_record("WorkTerms", terms)
    return terms
