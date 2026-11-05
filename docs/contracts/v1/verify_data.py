"""Check approved Q5 design shapes and illustrative data-lifetime invariants.

No real storage, transfer, validator, deletion, authentication or backup restore
is exercised. Declared security guards are examples, never operational evidence.
"""

from __future__ import annotations

from typing import Any

from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry
from verify import load, reject_retrieval, timestamp


def retention_errors(record: dict[str, Any]) -> list[str]:
    errors = []
    if timestamp(record["deleteBy"]) <= timestamp(record["collectedAt"]):
        errors.append("retention_time_order")
    for expiry in record["sourceDeleteBy"]:
        if timestamp(record["deleteBy"]) > timestamp(expiry):
            errors.append("retention_extends_source")
    if len(record["sourceRefs"]) != len(record["sourceDeleteBy"]):
        errors.append("retention_lineage_incomplete")
    return errors


def data_errors(
    name: str, record: dict[str, Any], profile: dict[str, Any]
) -> list[str]:
    errors = []
    if name == "RetentionBinding":
        return retention_errors(record)
    if "retention" in record:
        errors.extend(retention_errors(record["retention"]))
    if name == "ObservationRecord":
        if record["timestampAssessment"] == "validated":
            observed = timestamp(record["observedAt"])
            received = timestamp(record["receivedAt"])
            fresh = timestamp(record["freshUntil"])
            if observed > received:
                errors.append("observation_future_time")
            if (fresh - min(observed, received)).total_seconds() > profile[
                "observationFreshSeconds"
            ]:
                errors.append("observation_freshness_extended")
        elif record["decisionView"] == "eligible":
            errors.append("untrusted_observation_eligible")
        if timestamp(record["freshUntil"]) > timestamp(record["retention"]["deleteBy"]):
            errors.append("freshness_extends_retention")
    elif name == "ArtifactManifest":
        reference = record["artifactRef"]
        if reference.get("sha256") and reference["sha256"] != record["contentSha256"]:
            errors.append("artifact_reference_digest")
        if record["sizeBytes"] > profile["artifactBytes"]:
            errors.append("artifact_too_large")
        if record["state"] == "available":
            if not (
                timestamp(record["createdAt"])
                <= timestamp(record["availableAt"])
                < timestamp(record["retention"]["deleteBy"])
            ):
                errors.append("artifact_availability_time")
    elif name == "ArtifactTransfer":
        if record["receivedBytes"] > record["declaredBytes"]:
            errors.append("transfer_size_mismatch")
        if timestamp(record["dueBy"]) > min(
            timestamp(record["authorityEndsAt"]), timestamp(record["dataDeleteBy"])
        ):
            errors.append("transfer_extends_authority")
        if record["state"] == "complete":
            if record["receivedBytes"] != record["declaredBytes"]:
                errors.append("transfer_size_mismatch")
            if record["expectedSha256"] != record["actualSha256"]:
                errors.append("transfer_digest_mismatch")
            if not (
                timestamp(record["startedAt"])
                <= timestamp(record["finishedAt"])
                < timestamp(record["dueBy"])
            ):
                errors.append("transfer_after_deadline")
    elif name == "ValidationAttempt":
        outcome = record["outcome"]
        if (
            outcome.get("validatorAgentId", record["validatorAgentId"])
            != record["validatorAgentId"]
        ):
            errors.append("validation_actor_mismatch")
        if record["resultRef"].get("sha256") != record["resultSha256"]:
            errors.append("validation_result_digest_mismatch")
        if timestamp(record["finishedAt"]) >= timestamp(record["evidenceDeleteBy"]):
            errors.append("validation_after_evidence_expiry")
        if timestamp(record["finishedAt"]) >= timestamp(record["authorityEndsAt"]):
            errors.append("validation_after_authority")
        duration = (
            timestamp(record["finishedAt"]) - timestamp(record["startedAt"])
        ).total_seconds()
        if duration < 0 or duration > profile["validatorSeconds"]:
            errors.append("validation_time_bound")
        if record["attempt"] > 1 + profile["additionalValidationAttempts"]:
            errors.append("validation_attempt_limit")
        if outcome["state"] in ("passed", "failed"):
            if outcome["checkRef"] != record["validatorRef"]:
                errors.append("validation_check_mismatch")
    elif name == "PerformanceSample":
        if record.get("settledAt") and record.get("acceptedAt"):
            if timestamp(record["acceptedAt"]) > timestamp(record["settledAt"]):
                errors.append("performance_time_order")
    elif name == "DeletionReport":
        if record["localContent"] == "deleted":
            if "accessBlockedAt" not in record or timestamp(
                record["accessBlockedAt"]
            ) > timestamp(record["reportedAt"]):
                errors.append("deletion_access_not_blocked")
    elif name == "DataProfile":
        if record["artifactBytes"] > record["agentArtifactBytes"]:
            errors.append("artifact_quota_order")
        if record["transferIdleSeconds"] > record["transferTotalSeconds"]:
            errors.append("transfer_timeout_order")
    return errors


def verify_data() -> None:
    bundle = load("protocol.schema.json")
    examples = load("data-examples.json")
    profile = load("reference-data-profile.json")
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
                else data_errors(case["schema"], case["data"], profile)
            )
            if category == "valid" and errors:
                raise ValueError(f"Q5 valid example failed: {case['name']}: {errors}")
            if category == "invalid" and case["expectedError"] not in errors:
                raise ValueError(
                    f"Q5 invalid example did not fail: {case['name']}: {errors}"
                )
    for case in examples["lineageExamples"]:
        expiry = min([case["localExpiry"], *case["sourceExpiries"]], key=timestamp)
        if expiry != case["expected"]:
            raise ValueError(f"Lineage expiry example disagrees: {case['name']}")
    for case in examples["transferExamples"]:
        if set(case["guards"]) != set(examples["transferGuards"]):
            raise ValueError(f"Incomplete transfer guards: {case['name']}")
        if not all(isinstance(value, bool) for value in case["guards"].values()):
            raise ValueError(f"Invalid declared transfer guard: {case['name']}")
        if all(case["guards"].values()) != case["allowed"]:
            raise ValueError(f"Transfer guard outcome disagrees: {case['name']}")
    for case in examples["restoreExamples"]:
        allowed = case["payloadAvailable"] and case["ledgerCurrent"]
        if allowed != case["dispatchAllowed"]:
            raise ValueError(f"Restore availability example disagrees: {case['name']}")
    expected = next(
        case["data"] for case in examples["valid"] if case["schema"] == "DataProfile"
    )
    if expected != profile:
        raise ValueError("Reference data profile diverged from the approved example")
    print(
        f"Q5 design verified: {len(examples['valid'])} valid records, "
        f"{len(examples['invalid'])} invalid records, "
        f"{len(examples['lineageExamples'])} lineage, "
        f"{len(examples['transferExamples'])} declared transfer and "
        f"{len(examples['restoreExamples'])} restore examples."
    )


if __name__ == "__main__":
    verify_data()
