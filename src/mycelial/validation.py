"""Classify requester checks without changing the provider execution observation."""

from mycelial.decisions import DecisionResult


def assess_validation(
    schema_passed: bool, suitable: bool, result: DecisionResult | None
) -> tuple[str, str, bool]:
    """Return application state, safe reason and eligibility for one local error retry.

    Worker reasons/evidence are deliberately excluded from control metadata. A
    genuine rejection is final for this binding; no suitable check is unverified.
    """
    if not schema_passed:
        return "unverified", "schema_invalid", False
    if not suitable:
        return "unverified", "no_validator", False
    if result is None or result.state != "valid" or result.output is None:
        if (
            result is not None
            and result.process is not None
            and result.process.execution == "completed"
        ):
            return "unverified", "invalid_output", False
        return "unverified", "execution_error", True
    if result.output.get("state") == "passed":
        return "passed", "checked", False
    if result.output.get("state") == "failed":
        return "failed", "rejected", False
    if result.output.get("state") == "unverified":
        return "unverified", "check_unverified", False
    return "unverified", "invalid_output", False
