"""Check Q6 API and Q7 application specification artifacts offline.

This validates OpenAPI/record shapes, references and synthetic binding examples.
It does not call an API, issue credentials, run a capability or qualify security.
"""

from __future__ import annotations

import hashlib
import re
from copy import deepcopy
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from openapi_spec_validator import validate
from referencing import Registry
from verify import digest, load, reject_retrieval, timestamp

ROOT = Path(__file__).resolve().parent


def api_errors(
    name: str, record: dict[str, Any], fixtures: dict[str, Any]
) -> list[str]:
    errors = []
    if name == "DisclosureRecord":
        request = record["request"]
        if record["requestSha256"] != digest(request):
            errors.append("disclosure_digest_mismatch")
        if timestamp(record["expiresAt"]) > min(
            timestamp(request["completeBy"]), timestamp(request["deleteBy"])
        ):
            errors.append("disclosure_extends_authority")
        if record["claimState"] == "claimed":
            if record["claimedByAgentId"] != request["recipientAgentId"]:
                errors.append("disclosure_claimant_mismatch")
            if not (
                timestamp(record["createdAt"])
                <= timestamp(record["claimedAt"])
                < timestamp(record["expiresAt"])
            ):
                errors.append("disclosure_claim_after_expiry")
    elif name == "DisclosureClaim":
        original = fixtures["disclosureRecord"]
        if (
            record["disclosureId"] != original["disclosureId"]
            or record["requestSha256"] != original["requestSha256"]
            or record["transferId"] != original["request"]["transferId"]
        ):
            errors.append("disclosure_claim_binding_mismatch")
    elif name == "BackupControlManifest":
        if timestamp(record["deleteBy"]) <= timestamp(record["createdAt"]):
            errors.append("backup_time_order")
    return errors


def inline_openapi_schema_refs(value: Any) -> Any:
    """Rewrite already-trusted local bundle refs for an in-memory OpenAPI check."""
    if isinstance(value, dict):
        output = {}
        for key, child in value.items():
            if (
                key == "$ref"
                and isinstance(child, str)
                and child.startswith("#/$defs/")
            ):
                output[key] = child.replace("#/$defs/", "#/components/schemas/", 1)
            else:
                output[key] = inline_openapi_schema_refs(child)
        return output
    if isinstance(value, list):
        return [inline_openapi_schema_refs(child) for child in value]
    return value


def verify_api() -> None:
    bundle = load("protocol.schema.json")
    examples = load("api-examples.json")
    routes = load("api-routes.json")
    spec = load("openapi.json")
    registry = Registry(retrieve=reject_retrieval)
    for category in ("valid", "invalid"):
        for case in examples[category]:
            selected = {
                "$schema": bundle["$schema"],
                "$defs": bundle["$defs"],
                "$ref": f"#/$defs/{case['schema']}",
            }
            validator = Draft202012Validator(
                selected, format_checker=FormatChecker(), registry=registry
            )
            shape_errors = list(validator.iter_errors(case["data"]))
            errors = (
                ["shape"]
                if shape_errors
                else api_errors(case["schema"], case["data"], examples)
            )
            if category == "valid" and errors:
                raise ValueError(f"Q6 valid example failed: {case['name']}: {errors}")
            if category == "invalid" and case["expectedError"] not in errors:
                raise ValueError(
                    f"Q6 invalid example did not fail: {case['name']}: {errors}"
                )

    operations = set()
    route_pairs = set()
    for route in routes:
        operation = spec["paths"][route["path"]][route["method"].lower()]
        if (
            operation["operationId"] != route["operationId"]
            or route["operationId"] in operations
        ):
            raise ValueError("Duplicate or mismatched API operation")
        operations.add(route["operationId"])
        route_pairs.add((route["path"], route["method"].lower()))
        for schema_name in (route["requestSchema"], route["responseSchema"]):
            if (
                schema_name not in (None, "binary")
                and schema_name not in bundle["$defs"]
            ):
                raise ValueError("API references an undefined record")
        if str(route["status"]) not in operation["responses"]:
            raise ValueError("API response status diverged from route catalogue")
        if operation["x-mycelial-audience"] != route["audience"]:
            raise ValueError("API audience annotation diverged")
        expected = set(re.findall(r"\{([^}]+)\}", route["path"]))
        actual = {
            param["name"]
            for param in operation.get("parameters", [])
            if param["in"] == "path"
        }
        if actual != expected:
            raise ValueError("Unbound API path parameter")
        if route["audience"] == "owner" and not route["scope"].startswith("owner:"):
            raise ValueError("Owner API is exposed under a peer scope")
    all_pairs = {
        (path, method) for path, methods in spec["paths"].items() for method in methods
    }
    if route_pairs != all_pairs:
        raise ValueError("OpenAPI and route catalogue coverage diverged")
    for name, schema in spec["components"]["schemas"].items():
        if (
            schema != {"$ref": "./protocol.schema.json#/$defs/" + name}
            or name not in bundle["$defs"]
        ):
            raise ValueError(
                "OpenAPI component is not an approved local bundle reference"
            )
    # Resolve only the checked local bundle in memory. The standards validator
    # receives no remote refs and cannot fetch arbitrary caller-selected schemas.
    in_memory = deepcopy(spec)
    in_memory["components"]["schemas"] = inline_openapi_schema_refs(bundle["$defs"])
    validate(in_memory)

    applications = load("reference-applications.json")
    for publication in applications["capabilities"]:
        selected = {
            "$schema": bundle["$schema"],
            "$defs": bundle["$defs"],
            "$ref": "#/$defs/CapabilityPublication",
        }
        Draft202012Validator(
            selected, format_checker=FormatChecker(), registry=registry
        ).validate(publication)
        if publication["contractRef"]["sha256"] != digest(publication["body"]):
            raise ValueError("Reference capability digest mismatch")
        for field in (
            "inputSchema",
            "outputSchema",
            "decisionMetadataSchema",
            "supportedConstraints",
        ):
            Draft202012Validator.check_schema(publication["body"][field])
    csv_fixture = applications["csvFixture"]
    content = (ROOT / csv_fixture["path"]).read_bytes()
    if (
        hashlib.sha256(content).hexdigest() != csv_fixture["sha256"]
        or len(content) != csv_fixture["sizeBytes"]
    ):
        raise ValueError("Synthetic CSV fixture identity changed")
    if len(content.splitlines()) != 1001:
        raise ValueError("Synthetic CSV fixture row count changed")
    csv_contract, checksum_contract = applications["capabilities"]
    Draft202012Validator(csv_contract["body"]["outputSchema"]).validate(
        csv_fixture["expected"]
    )
    for fixture in applications["checksumFixtures"]:
        raw = fixture["utf8"].encode("utf-8")
        expected = {"sha256": hashlib.sha256(raw).hexdigest(), "sizeBytes": len(raw)}
        if fixture["expected"] != expected:
            raise ValueError(
                "Checksum fixture does not match independent expected constants"
            )
        Draft202012Validator(checksum_contract["body"]["outputSchema"]).validate(
            expected
        )
    print(
        f"Q6/Q7 design verified: OpenAPI 3.1, {len(routes)} API operations, "
        f"{len(examples['valid'])} valid and {len(examples['invalid'])} invalid API records; "
        "two reference capability contracts and deterministic fixtures. No runtime tests run."
    )


if __name__ == "__main__":
    verify_api()
