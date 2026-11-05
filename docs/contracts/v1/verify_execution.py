"""Check approved Q2 record examples and declared recovery traces offline.

This checks specification artifacts. It does not launch workers, redeem real
allocations, authenticate a supervisor, or establish an external effect's truth.
"""

from __future__ import annotations

from copy import deepcopy
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry

from verify import digest, load, reject_retrieval, timestamp


ROOT = Path(__file__).resolve().parent


def intent_fingerprint(message: dict[str, Any]) -> str:
    """Commit stable request intent without a circular allocation reference."""
    request = deepcopy(message["payload"])
    request.pop("requestUnitRef")
    return digest({
        "protocolVersion": message["protocolVersion"],
        "networkId": message["networkId"],
        "requesterAgentId": message["senderAgentId"],
        "recipientAgentId": message["recipientAgentId"],
        "request": request,
    })


def binding_errors(binding: dict[str, Any]) -> list[str]:
    errors = []
    if binding["capabilityRef"]["providerAgentId"] != binding["recipientAgentId"]:
        errors.append("allocation_recipient_mismatch")
    if timestamp(binding["acceptBy"]) > timestamp(binding["completeBy"]):
        errors.append("allocation_deadline_order")
    if "inputDueBy" in binding:
        if not (timestamp(binding["acceptBy"]) <= timestamp(binding["inputDueBy"])
                <= timestamp(binding["completeBy"])):
            errors.append("allocation_deadline_order")
    if binding["scope"] == "goal_plan":
        if binding["requesterAgentId"] != binding["rootGoalRef"]["agentId"]:
            errors.append("fresh_goal_plan_requester_mismatch")
    elif binding["parentTaskRef"]["agentId"] != binding["requesterAgentId"]:
        errors.append("delegation_parent_requester_mismatch")
    return errors


def binding_matches_request(binding: dict[str, Any], message: dict[str, Any]) -> list[str]:
    errors = []
    request = message["payload"]
    for field in ("requestId", "operationId", "rootGoalRef", "capabilityRef", "acceptBy", "completeBy"):
        if binding[field] != request[field]:
            errors.append("request_allocation_binding_mismatch")
    for field in ("parentTaskRef", "inputDueBy"):
        if binding.get(field) != request.get(field):
            errors.append("request_allocation_binding_mismatch")
    for field, envelope_field in (("networkId", "networkId"),
                                  ("requesterAgentId", "senderAgentId"),
                                  ("recipientAgentId", "recipientAgentId")):
        if binding[field] != message[envelope_field]:
            errors.append("request_allocation_binding_mismatch")
    if binding["intentSha256"] != intent_fingerprint(message):
        errors.append("request_intent_digest_mismatch")
    return errors


def execution_errors(name: str, record: dict[str, Any]) -> list[str]:
    errors = []
    if name == "WorkerJob":
        context = record["context"]
        if context["kind"] == "task":
            if record["agentId"] != context["taskRef"]["agentId"]:
                errors.append("worker_task_owner_mismatch")
            if timestamp(record["completeBy"]) > timestamp(context["completeBy"]):
                errors.append("worker_extends_task_deadline")
        if record["role"] == "capability":
            if record["agentId"] != record["contractRef"]["providerAgentId"]:
                errors.append("worker_contract_provider_mismatch")
        if context["kind"] == "goal" and record["agentId"] != context["goalRef"]["agentId"]:
            errors.append("worker_goal_owner_mismatch")
    elif name == "ActionIntent":
        if record["agentId"] != record["taskRef"]["agentId"]:
            errors.append("action_task_owner_mismatch")
        if "dispatchedAt" in record:
            if timestamp(record["dispatchedAt"]) >= timestamp(record["completeBy"]):
                errors.append("action_dispatched_after_deadline")
            if timestamp(record["dispatchedAt"]) < timestamp(record["createdAt"]):
                errors.append("action_dispatch_precedes_intent")
    elif name in ("AllocationBinding", "AllocationRequest", "AllocationClaim", "AllocationRecord"):
        binding = record if name == "AllocationBinding" else record["binding"]
        errors.extend(binding_errors(binding))
        if name == "AllocationRecord":
            if record["authorityAgentId"] != binding["rootGoalRef"]["agentId"]:
                errors.append("allocation_authority_mismatch")
            if record["expiresAt"] != binding["acceptBy"]:
                errors.append("allocation_expiry_mismatch")
            if timestamp(record["issuedAt"]) >= timestamp(record["expiresAt"]):
                errors.append("allocation_issued_too_late")
            if record["state"] == "claimed":
                if record["claimedByAgentId"] != binding["recipientAgentId"]:
                    errors.append("allocation_claimant_mismatch")
                if not (timestamp(record["issuedAt"]) <= timestamp(record["claimedAt"])
                        < timestamp(record["expiresAt"])):
                    errors.append("allocation_claim_time_invalid")
                if "claimClosedAt" in record:
                    if timestamp(record["claimedAt"]) >= timestamp(record["claimClosedAt"]):
                        errors.append("claim_after_closure")
            observation = record["acceptanceObservation"]
            if observation["state"] != "unknown":
                if observation["reportedByAgentId"] != binding["recipientAgentId"]:
                    errors.append("acceptance_observer_mismatch")
            if observation["state"] == "accepted":
                if record["state"] != "claimed":
                    errors.append("acceptance_without_claim")
                if observation["taskRef"]["agentId"] != binding["recipientAgentId"]:
                    errors.append("acceptance_task_provider_mismatch")
    elif name == "CheckpointRecord":
        if record["agentId"] != record["taskRef"]["agentId"]:
            errors.append("checkpoint_owner_mismatch")
    elif name == "CapacitySnapshot":
        if record["pendingUsed"] + record["returnReservations"] > record["pendingLimit"]:
            errors.append("pending_capacity_exceeded")
        if record["runningUsed"] > record["runningLimit"]:
            errors.append("running_capacity_exceeded")
        if record["returnReservations"] != record["runningUsed"]:
            errors.append("missing_return_reservation")
        if record["uncertainRunning"] > record["runningUsed"]:
            errors.append("uncertain_running_not_counted")
    elif name == "RemoteConcurrencyReservation":
        if "taskRef" in record and record["taskRef"]["agentId"] != record["recipientAgentId"]:
            errors.append("remote_task_provider_mismatch")
    elif name == "RecoveryDecision":
        if record["mode"] == "continue_checkpoint" and record["agentId"] != record["taskRef"]["agentId"]:
            errors.append("recovery_owner_mismatch")
        if record["mode"] in ("continue_checkpoint", "request_new_attempt"):
            if timestamp(record["decidedAt"]) >= timestamp(record["originalCompleteBy"]):
                errors.append("recovery_after_deadline")
        if record["mode"] == "request_new_attempt":
            if record["newRequestSenderAgentId"] != record["agentId"]:
                errors.append("recovery_request_sender_mismatch")
            if record["newRequestId"] == record["originalRequestId"]:
                errors.append("reexecution_reuses_request_id")
            if timestamp(record["proposedCompleteBy"]) > timestamp(record["originalCompleteBy"]):
                errors.append("reexecution_extends_deadline")
    return errors


def verify_execution() -> None:
    bundle = load("protocol.schema.json")
    examples = load("execution-examples.json")
    registry = Registry(retrieve=reject_retrieval)
    for category in ("valid", "invalid"):
        for case in examples[category]:
            selected = {"$schema": bundle["$schema"], "$defs": bundle["$defs"],
                        "$ref": f"#/$defs/{case['schema']}"}
            validator = Draft202012Validator(selected, format_checker=FormatChecker(), registry=registry)
            shape_errors = list(validator.iter_errors(case["data"]))
            errors = ["shape"] if shape_errors else execution_errors(case["schema"], case["data"])
            if not shape_errors and case.get("compareRequest"):
                record = case["data"]
                binding = record if case["schema"] == "AllocationBinding" else record["binding"]
                errors.extend(binding_matches_request(binding, examples["requestMessage"]))
            if category == "valid" and errors:
                raise ValueError(f"Q2 valid example failed: {case['name']}: {errors}")
            if category == "invalid" and case["expectedError"] not in errors:
                raise ValueError(f"Q2 invalid example did not fail as intended: {case['name']}: {errors}")
    for case in examples["capacityTransitions"]:
        before = case["before"]
        after = deepcopy(before)
        for field, delta in case["delta"].items():
            after[field] += delta
        if bool(execution_errors("CapacitySnapshot", after)) == case["valid"]:
            raise ValueError(f"Capacity example disagrees with invariants: {case['name']}")
        if after != case["after"]:
            raise ValueError(f"Capacity transition arithmetic mismatch: {case['name']}")
    traces = load("execution-transitions.json")
    rules = {rule["id"]: rule for rule in traces["rules"]}
    if len(rules) != len(traces["rules"]):
        raise ValueError("Duplicate execution transition ID")
    for rule in rules.values():
        if not set(rule["guards"]) <= set(traces["guards"]):
            raise ValueError(f"Undocumented execution guard: {rule['id']}")
    for case in traces["examples"]:
        rule = rules[case["ruleId"]]
        if set(rule["guards"]) != set(case["guardValues"]):
            raise ValueError(f"Incomplete execution guard example: {case['name']}")
        permitted = case["from"] in rule["from"] and all(case["guardValues"].values())
        if permitted != case["permitted"]:
            raise ValueError(f"Execution guard example mismatch: {case['name']}")
    transition_text = (ROOT / "execution-and-recovery.md").read_text(encoding="utf-8")
    for rule in rules.values():
        fields = [rule["id"], rule["entity"], ", ".join(rule["from"]), rule["event"], rule["to"],
                  ", ".join(rule["guards"]) or "Trusted local observation; no fresh authority",
                  " ".join(rule["effects"])]
        if transition_text.count("| " + " | ".join(fields) + " |") != 1:
            raise ValueError(f"Execution transition table is out of sync: {rule['id']}")
    for name, description in traces["guards"].items():
        if transition_text.count(f"| `{name}` | {description} |") != 1:
            raise ValueError(f"Execution guard table is out of sync: {name}")
    print(f"Q2 examples: {len(examples['valid'])} valid, {len(examples['invalid'])} invalid; "
          f"{len(examples['capacityTransitions'])} capacity transitions checked.")
    print(f"Q2 transitions: {len(rules)} rules and {len(traces['examples'])} guard examples checked.")
    print("These are design checks; worker isolation and distributed recovery are not implemented.")


if __name__ == "__main__":
    verify_execution()
