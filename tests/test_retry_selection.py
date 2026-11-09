"""Check safety at the installed requester's provider-selection boundary."""

import json
from pathlib import Path
from uuid import UUID

import pytest
import rfc8785

from mycelial.capabilities import CapabilityDefinition
from mycelial.services.requester import RetrySelection
from mycelial.services.settings import ServiceFault

pytestmark = pytest.mark.acceptance("A04", "A06", "A55", "A67")


def selection(provider: UUID, mode: str) -> RetrySelection:
    """Use the independent approved reference contract for compatible schema semantics."""
    body = json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
        "capabilities"
    ][0]["body"]
    body.update(providerAgentId=str(provider), retrySafety={"mode": mode})
    if mode == "conditional":
        body["retrySafety"]["conditions"] = "query the original ledger"
    publication = CapabilityDefinition.from_body(rfc8785.dumps(body)).publication()
    return RetrySelection(provider, dict(publication["contractRef"]), dict(publication["body"]))


def test_conditional_check_cannot_transfer_to_provider_with_same_reference() -> None:
    original = selection(UUID("00000000-0000-4000-8000-000000000001"), "conditional")
    original.validate_replacement(original)
    with pytest.raises(ServiceFault, match="retry_provider_mismatch"):
        original.validate_replacement(
            RetrySelection(
                UUID("00000000-0000-4000-8000-000000000002"),
                original.reference,
                original.definition,
            )
        )
    with pytest.raises(ServiceFault, match="retry_contract_changed"):
        original.validate_replacement(
            selection(UUID("00000000-0000-4000-8000-000000000002"), "conditional")
        )


def test_another_provider_requires_independent_repeat_safe_contract() -> None:
    original = selection(UUID("00000000-0000-4000-8000-000000000001"), "repeat_safe")
    original.validate_replacement(
        selection(UUID("00000000-0000-4000-8000-000000000002"), "repeat_safe")
    )
    with pytest.raises(ServiceFault, match="retry_contract_changed"):
        original.validate_replacement(
            selection(UUID("00000000-0000-4000-8000-000000000002"), "no_automatic_repeat")
        )
