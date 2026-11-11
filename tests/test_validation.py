"""Requester checks remain distinct from provider completion and schema conformance."""

from mycelial.decisions import DecisionResult
from mycelial.validation import assess_validation


def test_rejection_is_not_an_execution_error() -> None:
    assert assess_validation(
        True, True, DecisionResult("valid", {"state": "failed", "reasonCode": "bad"})
    ) == ("failed", "rejected", False)
    assert assess_validation(True, True, DecisionResult("unverified")) == (
        "unverified",
        "execution_error",
        True,
    )


def test_schema_failure_and_absent_validator_are_unverified() -> None:
    assert assess_validation(False, True, None) == ("unverified", "schema_invalid", False)
    assert assess_validation(True, False, None) == ("unverified", "no_validator", False)
