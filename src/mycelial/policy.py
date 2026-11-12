"""Bound declarative owner definitions; received content never installs code or facts.

The registry and evaluation inputs are trusted in-process integration seams for
installed broker/disclosure adapters. They are deliberately absent from HTTP.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
import tomllib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Any, Literal, cast

import rfc8785

from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body

FactType = Literal["string", "number", "boolean", "time"]
Effect = Literal["allow", "deny", "require_approval"]


@dataclass(frozen=True)
class PolicyRegistry:
    """Register only installed operation names and trusted typed fact adapters.

    Construct this from reviewed application code, never owner or peer input.
    Registration declares a type; it supplies neither a fact nor permission.
    Missing trusted adapters/facts remain unavailable and deny evaluation.
    """

    operations: frozenset[str] = frozenset(
        {
            "share.input",
            "work.request",
            "work.accept",
            "work.delegate",
            "action.execute",
            "configuration.publish",
            "configuration.backup",
        }
    )
    facts: Mapping[str, FactType] = field(
        default_factory=lambda: {
            "/data/classification": "string",
            "/identity/ownerId": "string",
            "/identity/agentId": "string",
            "/recipient/agentId": "string",
            "/recipient/networkId": "string",
            "/recipient/principalId": "string",
            "/recipient/kind": "string",
            "/configuration/kind": "string",
            "/configuration/sha256": "string",
            "/contract/name": "string",
            "/contract/version": "string",
            "/contract/sha256": "string",
            "/context/completeBy": "time",
        }
    )

    def __post_init__(self) -> None:
        """Snapshot trusted registrations so later dictionary mutation cannot widen them."""
        object.__setattr__(self, "operations", frozenset(self.operations))
        object.__setattr__(self, "facts", MappingProxyType(dict(self.facts)))


DEFAULT_REGISTRY = PolicyRegistry()


def _toml_bound(content: bytes) -> str:
    """Bound syntax nesting before tomllib allocates recursive arrays or inline tables."""
    if len(content) > 1048576:
        raise ServiceFault("payload_too_large", 413)
    try:
        source = content.decode("utf-8")
        index = depth = 0
        quote = ""
        while index < len(source):
            char = source[index]
            if quote:
                if source.startswith(quote, index):
                    index += len(quote)
                    quote = ""
                    continue
                if char == "\\" and quote.startswith('"'):
                    index += 2
                    continue
            elif char == "#":
                end = source.find("\n", index)
                index = len(source) if end < 0 else end
                continue
            elif char in "\"'":
                quote = char * 3 if source.startswith(char * 3, index) else char
                index += len(quote)
                continue
            elif char in "[{":
                depth += 1
                if depth > 32:
                    raise ValueError
            elif char in "]}":
                depth -= 1
            index += 1
        return source
    except UnicodeError, ValueError:
        raise ServiceFault("invalid_request", 400) from None


def bounded_model(value: dict[str, Any]) -> dict[str, Any]:
    """Restrict normalised JSON work before recursive schema/condition processing."""
    pending: list[tuple[Any, int]] = [(value, 0)]
    count = 0
    while pending:
        item, depth = pending.pop()
        count += 1
        if count > 4096 or depth > 24:
            raise ServiceFault("invalid_request", 400)
        if isinstance(item, dict):
            if any(type(key) is not str for key in item):
                raise ServiceFault("invalid_request", 400)
            pending.extend((child, depth + 1) for child in item.values())
        elif isinstance(item, list):
            pending.extend((child, depth + 1) for child in item)
        elif item is not None and type(item) not in {str, int, float, bool}:
            raise ServiceFault("invalid_request", 400)
    try:
        # Canonical JSON is a fingerprint profile, not a parser: RFC 8785 writes
        # 1.0 as 1. Preserve original JSON scalar types until strict validation.
        return decode_body(json.dumps(value, allow_nan=False, ensure_ascii=False).encode())
    except ValueError, TypeError:
        raise ServiceFault("invalid_request", 400) from None


def scalar_valid(value: Any, kind: str) -> bool:
    """Use exact scalar types; UTC instants have no implicit timezone/coercion."""
    if kind == "string":
        return type(value) is str
    if kind == "boolean":
        return type(value) is bool
    if kind == "number":
        try:
            return type(value) in {int, float} and math.isfinite(value)
        except OverflowError:
            # An adapter can supply a Python integer outside the numeric domain;
            # it remains an invalid required fact rather than an evaluator crash.
            return False
    if kind == "time":
        try:
            return (
                type(value) is str
                and re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z", value)
                is not None
                and datetime.fromisoformat(value).tzinfo is not None
            )
        except ValueError:
            return False
    return False


def validate_condition(condition: dict[str, Any], registry: PolicyRegistry) -> None:
    """Validate declared operators, registered types and literal domains without I/O."""
    if "not" in condition:
        validate_condition(condition["not"], registry)
        return
    for group in ("all", "any"):
        if group in condition:
            for child in condition[group]:
                validate_condition(child, registry)
            return
    kind = condition["valueType"]
    if registry.facts.get(condition["fact"]) != kind:
        raise ServiceFault("invalid_request", 400)
    value = condition["value"]
    values = value if condition["op"] == "in" and isinstance(value, list) else [value]
    if condition["op"] == "in" and (not isinstance(value, list) or not value):
        raise ServiceFault("invalid_request", 400)
    if any(not scalar_valid(item, kind) for item in values):
        raise ServiceFault("invalid_request", 400)
    if condition["op"] in {"lt", "lte", "gt", "gte"} and kind not in {"number", "time"}:
        raise ServiceFault("invalid_request", 400)


def validate_policy(
    value: dict[str, Any], registry: PolicyRegistry = DEFAULT_REGISTRY
) -> dict[str, Any]:
    """Validate a complete immutable policy without activating or running its checks."""
    body = bounded_model(value)
    validate_record("PolicyDefinition", body)
    if (
        type(body["schemaVersion"]) is not int
        or len(body["rules"]) > 128
        or len(body["customChecks"]) > 8
    ):
        raise ServiceFault("invalid_request", 400)
    rule_ids: set[str] = set()
    for rule in body["rules"]:
        if rule["ruleId"] in rule_ids or not set(rule["operations"]) <= registry.operations:
            raise ServiceFault("invalid_request", 400)
        rule_ids.add(rule["ruleId"])
        validate_condition(rule["when"], registry)
    return body


def parse_policy_toml(
    content: bytes, registry: PolicyRegistry = DEFAULT_REGISTRY
) -> dict[str, Any]:
    """Strictly normalise owner TOML; dates must be quoted and JSON-compatible."""
    try:
        return validate_policy(tomllib.loads(_toml_bound(content)), registry)
    except tomllib.TOMLDecodeError, RecursionError:
        raise ServiceFault("invalid_request", 400) from None


def definition_reference(body: dict[str, Any]) -> dict[str, str]:
    """Fingerprint every semantic field using Q6's non-circular self-ref profile."""
    normal = bounded_model(body)
    reference = normal.get("definitionRef", normal.get("handlerRef"))
    if reference is not None:
        name, version = reference["name"], reference["version"]
        normal.pop("definitionRef", None)
        normal.pop("handlerRef", None)
        normal["name"], normal["version"] = name, version
    else:
        name, version = normal["name"], normal["version"]
    return {
        "name": name,
        "version": version,
        "sha256": hashlib.sha256(rfc8785.dumps(normal)).hexdigest(),
    }


@dataclass(frozen=True)
class PolicyDecision:
    """Expose a safe decision; it is evidence, never a reusable execution credential."""

    effect: Effect
    reason_code: str
    rule_ids: tuple[str, ...] = ()


def _matches(condition: dict[str, Any], facts: Mapping[str, Any]) -> bool:
    if "not" in condition:
        return not _matches(condition["not"], facts)
    if "all" in condition:
        results = [_matches(child, facts) for child in condition["all"]]
        return all(results)
    if "any" in condition:
        results = [_matches(child, facts) for child in condition["any"]]
        return any(results)
    fact = facts.get(condition["fact"])
    kind = condition["valueType"]
    if not scalar_valid(fact, kind):
        raise ValueError("required_fact_unavailable")
    literal = condition["value"]
    operation = condition["op"]
    if kind == "time":
        fact = datetime.fromisoformat(cast(str, fact))
        literal = (
            [datetime.fromisoformat(item) for item in literal]
            if operation == "in"
            else datetime.fromisoformat(literal)
        )
    if operation == "in":
        return fact in literal
    if operation == "eq":
        return bool(fact == literal)
    if operation == "lt":
        return bool(fact < literal)
    if operation == "lte":
        return bool(fact <= literal)
    if operation == "gt":
        return bool(fact > literal)
    return bool(fact >= literal)


def evaluate_policy(
    policy: dict[str, Any],
    operation: str,
    trusted_facts: Mapping[str, Any],
    registry: PolicyRegistry = DEFAULT_REGISTRY,
    *,
    custom_check: Callable[[dict[str, str]], Effect] | None = None,
) -> PolicyDecision:
    """Evaluate installed trusted facts; no HTTP caller supplies this mapping.

    This matcher cannot establish identity, membership, installed code, exact
    approval consumption or dispatch authority. The transaction-local store guard
    rechecks mandatory boundaries independently. All required facts are evaluated
    even inside branches that ordinary boolean short-circuiting would skip.
    """
    try:
        body = validate_policy(policy, registry)
        if operation not in registry.operations:
            return PolicyDecision("deny", "operation_unavailable")
        matched = [
            rule
            for rule in body["rules"]
            if operation in rule["operations"] and _matches(rule["when"], trusted_facts)
        ]
        ids = tuple(rule["ruleId"] for rule in matched)
        if not matched or any(rule["effect"] == "deny" for rule in matched):
            return PolicyDecision("deny", "policy_denied", ids)
        check_effects: list[Effect] = []
        if body["customChecks"]:
            if custom_check is None:
                return PolicyDecision("deny", "custom_check_unavailable", ids)
            try:
                check_effects = [custom_check(reference) for reference in body["customChecks"]]
            except Exception:
                return PolicyDecision("deny", "custom_check_denied", ids)
            if any(effect not in {"allow", "require_approval"} for effect in check_effects):
                return PolicyDecision("deny", "custom_check_denied", ids)
        if "require_approval" in check_effects or any(
            rule["effect"] == "require_approval" for rule in matched
        ):
            return PolicyDecision("require_approval", "owner_approval_required", ids)
        return PolicyDecision("allow", "policy_allowed", ids)
    except ServiceFault, ValueError, TypeError, KeyError:
        return PolicyDecision("deny", "policy_evaluation_failed")


def verify_definition(registration: dict[str, Any], expected: dict[str, str]) -> dict[str, Any]:
    """Verify immutable body identity at SDK/restore boundaries, never trust its row ID."""
    try:
        normal = bounded_model(registration)
        validate_record("DefinitionRegistration", normal)
        validate_record("DefinitionRef", expected)
        if definition_reference(normal["body"]) != expected:
            raise ValueError
        return normal
    except ServiceFault, ValueError, TypeError, KeyError:
        raise ServiceFault("invalid_service_response") from None
