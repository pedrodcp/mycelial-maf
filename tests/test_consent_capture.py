"""Reject unbounded or ambiguous owner-consent evidence before custody accepts it."""

from __future__ import annotations

from uuid import uuid4

import pytest

pytestmark = pytest.mark.acceptance("A55", "A77", "A82")


def _consent(**changes: object) -> dict[str, object]:
    value: dict[str, object] = {
        "kind": "content_consent_changed",
        "intentHash": "0" * 64,
        "contentId": str(uuid4()),
        "contentSha256": "a" * 64,
        "metadataSha256": "b" * 64,
        "beforeRevision": 1,
        "afterRevision": 2,
        "beforeAllowed": False,
        "allowed": True,
        "captureMode": "prior_intent",
    }
    return value | changes


@pytest.mark.parametrize(
    "changes",
    [
        {"allowed": 1},
        {"beforeRevision": True},
        {"beforeRevision": 0},
        {"afterRevision": 1},
        {"afterRevision": 3},
        {"afterRevision": 2**53},
        {"captureMode": "observed_denial", "allowed": True},
        {"explanation": "private owner material"},
    ],
)
def test_consent_capsule_rejects_invalid_or_private_evidence(changes: dict[str, object]) -> None:
    from mycelial.services.recovery_journal import ContentConsentCapsule

    with pytest.raises(ValueError):
        ContentConsentCapsule.model_validate(_consent(**changes))


def test_late_denial_observation_cannot_claim_independently_prior_capture() -> None:
    from mycelial.services.recovery_journal import ContentConsentCapsule

    planned = ContentConsentCapsule.model_validate(_consent(allowed=False))
    observed = ContentConsentCapsule.model_validate(
        planned.model_dump() | {"captureMode": "observed_denial"}
    )
    assert observed.transition_binding() != planned.transition_binding()


def test_consent_intent_binds_both_revisions_and_the_owner_decision() -> None:
    from mycelial.services.recovery_journal import ContentConsentCapsule

    allowed = ContentConsentCapsule.model_validate(_consent())
    denied = ContentConsentCapsule.model_validate(allowed.model_dump() | {"allowed": False})
    assert allowed.transition_binding() != denied.transition_binding()
    linked = ContentConsentCapsule.model_validate(allowed.model_dump() | {"intentHash": "c" * 64})
    assert linked.transition_binding() == allowed.transition_binding()
