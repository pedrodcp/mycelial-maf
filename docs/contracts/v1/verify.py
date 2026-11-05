"""Verify Q1 design artifacts. This is not an agent runtime or policy engine.

Run with the dependencies in verification-requirements.txt. Schema references
are resolved locally; this tool never retrieves a received schema over a network.
"""

from __future__ import annotations

from datetime import datetime
import hashlib
import json
import math
from pathlib import Path
import sys
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import SchemaError
from referencing import Registry
from referencing.exceptions import NoSuchResource
import rfc8785


ROOT = Path(__file__).resolve().parent


def reject_constant(value: str) -> None:
    raise ValueError(f"Non-JSON numeric constant: {value}")


def unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON object key")
        result[key] = value
    return result


def strict_loads(text: str) -> Any:
    value = json.loads(
        text, object_pairs_hook=unique_object,
        parse_constant=reject_constant, parse_float=finite_float,
    )
    # Use the selected canonicalisation library to reject unsupported integers
    # and invalid Unicode rather than silently converting signed/hashed data.
    rfc8785.dumps(value)
    return value


def finite_float(value: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed):
        raise ValueError("JSON number exceeds the supported finite numeric range")
    return parsed


def load(name: str) -> Any:
    return strict_loads((ROOT / name).read_text(encoding="utf-8"))


def reject_retrieval(uri: str) -> None:
    raise NoSuchResource(ref=uri)


def schema_references_are_local(value: Any) -> bool:
    """Inspect schema positions, leaving values in const/enum annotations as data."""
    if isinstance(value, dict):
        for key in ("$ref", "$dynamicRef"):
            if key in value and (not isinstance(value[key], str) or not value[key].startswith("#")):
                return False
        maps = ("$defs", "properties", "patternProperties", "dependentSchemas")
        singles = ("additionalProperties", "unevaluatedProperties", "propertyNames", "items",
                   "contains", "unevaluatedItems", "if", "then", "else", "not", "contentSchema")
        arrays = ("allOf", "anyOf", "oneOf", "prefixItems")
        for key in maps:
            if isinstance(value.get(key), dict):
                if not all(schema_references_are_local(child) for child in value[key].values()):
                    return False
        for key in singles:
            if key in value and not schema_references_are_local(value[key]):
                return False
        for key in arrays:
            if isinstance(value.get(key), list):
                if not all(schema_references_are_local(child) for child in value[key]):
                    return False
    return True


def timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def digest(value: Any) -> str:
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def deadline_errors(record: dict[str, Any]) -> list[str]:
    errors = []
    if timestamp(record["acceptBy"]) > timestamp(record["completeBy"]):
        errors.append("acceptance_after_completion_deadline")
    if "inputDueBy" in record:
        if not (timestamp(record["acceptBy"]) <= timestamp(record["inputDueBy"])
                <= timestamp(record["completeBy"])):
            errors.append("invalid_input_deadline_order")
    root = record["rootGoalRef"]
    allocation = record["requestUnitRef"]
    if (root["agentId"] != allocation["authorityAgentId"]
            or root["goalId"] != allocation["goalId"]):
        errors.append("allocation_authority_mismatch")
    return errors


def graph_errors(record: dict[str, Any]) -> list[str]:
    errors = []
    steps = record["steps"]
    ids = [step["stepId"] for step in steps]
    if len(ids) != len(set(ids)):
        return ["duplicate_step_id"]
    edges = {}
    for step in steps:
        dependencies = [item["stepId"] for item in step["dependencies"]]
        if len(dependencies) != len(set(dependencies)):
            errors.append("duplicate_dependency")
        if any(dependency not in ids for dependency in dependencies):
            errors.append("unknown_dependency")
        edges[step["stepId"]] = set(dependencies)
        if ("selectedContractRef" in step
                and step["selectedContractRef"]["name"] != step["capabilityName"]):
            errors.append("selected_capability_mismatch")
        targets = []
        for binding in step["inputBindings"]:
            source = binding["source"]
            if source["kind"] == "step_output" and source["stepId"] not in dependencies:
                errors.append("output_binding_without_dependency")
            # Compare decoded pointer segments, not raw prefix text.
            pointer = binding["targetPointer"]
            segments = [] if not pointer else [
                segment.replace("~1", "/").replace("~0", "~")
                for segment in pointer[1:].split("/")
            ]
            for previous in targets:
                length = min(len(previous), len(segments))
                if previous[:length] == segments[:length]:
                    errors.append("overlapping_input_targets")
            targets.append(segments)
    if "unknown_dependency" not in errors:
        remaining = dict(edges)
        while remaining:
            ready = {key for key, dependencies in remaining.items() if not dependencies}
            if not ready:
                errors.append("dependency_cycle")
                break
            remaining = {
                key: dependencies - ready for key, dependencies in remaining.items()
                if key not in ready
            }
    return errors


def semantic_errors(name: str, record: dict[str, Any]) -> list[str]:
    """Check local data invariants, not authentication or distributed execution."""
    errors = []
    if name in ("WorkRequest", "WorkTerms"):
        errors.extend(deadline_errors(record))
    elif name == "CapabilityPublication":
        body = record["body"]
        reference = record["contractRef"]
        for field in ("providerAgentId", "name", "version"):
            if body[field] != reference[field]:
                errors.append("contract_identity_mismatch")
        for field in ("decisionMetadataSchema", "inputSchema", "outputSchema", "supportedConstraints"):
            try:
                Draft202012Validator.check_schema(body[field])
            except SchemaError:
                errors.append("invalid_embedded_schema")
            if not schema_references_are_local(body[field]):
                errors.append("external_schema_reference")
        try:
            if digest(body) != reference["sha256"]:
                errors.append("contract_digest_mismatch")
        except rfc8785.CanonicalizationError:
            errors.append("unsupported_canonical_json_value")
    elif name == "RequestDecision" and record["decision"] == "accepted":
        terms = record["acceptedTerms"]
        errors.extend(deadline_errors(terms))
        if record["taskRef"]["agentId"] != record["providerAgentId"]:
            errors.append("task_provider_mismatch")
        if terms["capabilityRef"]["providerAgentId"] != record["providerAgentId"]:
            errors.append("contract_provider_mismatch")
        if terms["requestId"] != record["requestId"]:
            errors.append("accepted_request_mismatch")
        if timestamp(record["decidedAt"]) >= timestamp(terms["acceptBy"]):
            errors.append("acceptance_deadline_reached")
    elif name in ("TaskView", "ProviderTaskObservation"):
        terms = record["acceptedTerms"]
        errors.extend(deadline_errors(terms))
        if record["taskRef"]["agentId"] != terms["capabilityRef"]["providerAgentId"]:
            errors.append("task_contract_provider_mismatch")
        expired_early = (
            record["lifecycle"] == "expired"
            and timestamp(record["updatedAt"]) < timestamp(terms["completeBy"])
        )
        if expired_early:
            # Missing input can expire a task earlier than its overall deadline.
            due = terms.get("inputDueBy") if record["outcomeReason"] == "input_not_received" else None
            if due is None or timestamp(record["updatedAt"]) < timestamp(due):
                errors.append("premature_task_expiry")
        if record["lifecycle"] == "completed":
            if timestamp(record["executionObservation"]["observedAt"]) >= timestamp(terms["completeBy"]):
                errors.append("late_completion_must_preserve_expiry")
    elif name == "GoalRecord":
        budget = record["workBudget"]
        if budget["requestsUsed"] > budget["requestLimit"]:
            errors.append("request_allowance_exceeded")
        if budget["revisionsUsed"] > budget["revisionLimit"]:
            errors.append("revision_allowance_exceeded")
        if (
            record["lifecycle"] == "expired"
            and timestamp(record["updatedAt"]) < timestamp(record["deadline"])
        ):
            errors.append("premature_goal_expiry")
        if record["lifecycle"] == "achieved" and "deadline" in record:
            if timestamp(record["satisfaction"]["checkedAt"]) >= timestamp(record["deadline"]):
                errors.append("goal_achievement_after_deadline")
    elif name in ("PlanRevision", "PlanningMethod"):
        errors.extend(graph_errors(record))
    elif name == "ProtocolMessage":
        payload_types = {
            "work.request": "WorkRequest", "request.decision": "RequestDecision",
            "task.report": "ProviderTaskObservation", "task.cancel": "CancelTask",
            "task.input": "TaskInput", "work.withdraw": "Withdrawal",
        }
        payload = record["payload"]
        kind = record["kind"]
        errors.extend(semantic_errors(payload_types[kind], payload))
        if (
            kind == "work.request"
            and payload["capabilityRef"]["providerAgentId"] != record["recipientAgentId"]
        ):
            errors.append("message_contract_recipient_mismatch")
        if kind == "request.decision":
            if (payload["providerAgentId"] != record["senderAgentId"]
                    or payload["requesterAgentId"] != record["recipientAgentId"]):
                errors.append("message_decision_principal_mismatch")
        if kind == "task.report":
            if (payload["taskRef"]["agentId"] != record["senderAgentId"]
                    or payload["requesterAgentId"] != record["recipientAgentId"]):
                errors.append("message_report_principal_mismatch")
        if (
            kind in ("task.cancel", "task.input")
            and payload["taskRef"]["agentId"] != record["recipientAgentId"]
        ):
            errors.append("message_task_recipient_mismatch")
    elif name == "OutgoingIntent":
        errors.extend(semantic_errors("ProtocolMessage", record["message"]))
    return errors


def request_contract_errors(record: dict[str, Any], capabilities: list[dict[str, Any]]) -> list[str]:
    """Validate request data against the matching, locally supplied contract."""
    matches = [item for item in capabilities if item["contractRef"] == record["capabilityRef"]]
    if len(matches) != 1:
        return ["contract_unavailable"]
    body = matches[0]["body"]
    inputs = [("decisionMetadataSchema", record["decisionMetadata"]),
              ("supportedConstraints", record.get("constraints", {}))]
    if record["inputDelivery"]["mode"] == "inline":
        inputs.append(("inputSchema", record["inputDelivery"]["input"]))
    errors = []
    for field, value in inputs:
        validator = Draft202012Validator(
            body[field], format_checker=FormatChecker(), registry=Registry(retrieve=reject_retrieval)
        )
        if not validator.is_valid(value):
            errors.append(f"contract_{field}_mismatch")
    return errors


def verify() -> None:
    bundle = load("protocol.schema.json")
    Draft202012Validator.check_schema(bundle)
    if not schema_references_are_local(bundle):
        raise ValueError("Contract bundle contains a nonlocal schema reference")
    registry = Registry(retrieve=reject_retrieval)
    validators = {}
    for name in bundle["$defs"]:
        selected = {"$schema": bundle["$schema"], "$defs": bundle["$defs"], "$ref": f"#/$defs/{name}"}
        validators[name] = Draft202012Validator(selected, format_checker=FormatChecker(), registry=registry)

    examples = load("examples.json")
    capabilities = examples["capabilities"]
    for publication in capabilities:
        validators["CapabilityPublication"].validate(publication)
        errors = semantic_errors("CapabilityPublication", publication)
        if errors:
            raise ValueError(f"Invalid capability fixture: {errors}")
    checked = 0
    for category in ("valid", "invalid"):
        for case in examples[category]:
            name = case["schema"]
            shape_errors = list(validators[name].iter_errors(case["data"]))
            errors = ["shape"] if shape_errors else semantic_errors(name, case["data"])
            if not shape_errors:
                if name == "WorkRequest":
                    errors.extend(request_contract_errors(case["data"], capabilities))
                elif name == "ProtocolMessage" and case["data"]["kind"] == "work.request":
                    errors.extend(request_contract_errors(case["data"]["payload"], capabilities))
            if category == "valid" and errors:
                raise ValueError(f"Valid example failed: {case['name']}: {errors}")
            if category == "invalid":
                if case["expectedError"] not in errors:
                    raise ValueError(f"Invalid example did not fail as intended: {case['name']}: {errors}")
            checked += 1
    for case in examples["invalidJson"]:
        try:
            strict_loads(case["text"])
        except ValueError:
            checked += 1
        else:
            raise ValueError(f"Invalid JSON accepted: {case['name']}")

    transitions = load("transitions.json")
    rules = {rule["id"]: rule for rule in transitions["rules"]}
    if len(rules) != len(transitions["rules"]):
        raise ValueError("Duplicate transition ID")
    for rule in rules.values():
        if not set(rule["guards"]) <= set(transitions["guards"]):
            raise ValueError(f"Undocumented transition guard: {rule['id']}")
    for case in transitions["examples"]:
        rule = rules[case["ruleId"]]
        if set(case["guardValues"]) != set(rule["guards"]):
            raise ValueError(f"Incomplete guard example: {case['name']}")
        permitted = case["from"] in rule["from"] and all(case["guardValues"].values())
        if permitted != case["permitted"]:
            raise ValueError(f"Transition example disagrees with guards: {case['name']}")

    transition_text = (ROOT / "state-transitions.md").read_text(encoding="utf-8")
    for rule in rules.values():
        fields = [
            rule["id"], rule["entity"], ", ".join(rule["from"]), rule["event"], rule["to"],
            ", ".join(rule["guards"]) or "Local observation; no new authority",
            " ".join(rule["effects"]),
        ]
        row = "| " + " | ".join(fields) + " |"
        if transition_text.count(row) != 1:
            raise ValueError(f"Transition table is out of sync: {rule['id']}")
    for name, description in transitions["guards"].items():
        if transition_text.count(f"| `{name}` | {description} |") != 1:
            raise ValueError(f"Guard table is out of sync: {name}")

    print(f"Schema bundle: {len(validators)} definitions checked; references remain local.")
    print(f"Examples: {len(examples['valid'])} valid, {len(examples['invalid'])} invalid, "
          f"{len(examples['invalidJson'])} invalid JSON; {checked} outcomes checked.")
    print(f"Transitions: {len(rules)} rules; {len(transitions['examples'])} guard examples checked.")
    print("These are contract checks, not runtime, authentication, fault, or capacity tests.")


if __name__ == "__main__":
    try:
        verify()
    except (ValueError, KeyError) as error:
        print(f"Contract verification failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
