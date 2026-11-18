"""Load the immutable Q7 reference contracts through the public capability SDK.

Each publication is re-identified with ``CapabilityDefinition.from_publication``:
the canonical RFC 8785 body must hash to the advertised ``contractRef.sha256``
and the reference must name the same provider, name and version. A changed
schema or bound therefore fails instead of silently publishing a new contract
under an old identity.
"""

from __future__ import annotations

import json
from pathlib import Path

import rfc8785

from mycelial.capabilities import CapabilityDefinition, CapabilityPublication

REFERENCE_APPLICATIONS = (
    Path(__file__).resolve().parents[2]
    / "docs"
    / "contracts"
    / "v1"
    / "reference-applications.json"
)
_MAX_DOCUMENT_BYTES = 1048576
_NAMES = frozenset({"profile.csv", "checksum.bytes"})


def load_reference_contracts(
    path: Path = REFERENCE_APPLICATIONS,
) -> dict[str, CapabilityPublication]:
    """Return verified publications keyed by capability name.

    Raises ``ServiceFault`` from the SDK when a body does not match its pinned
    digest, and ``ValueError`` when the document is oversized or does not hold
    exactly the two reference capabilities.
    """
    with path.open("rb") as source:
        content = source.read(_MAX_DOCUMENT_BYTES + 1)
    if len(content) > _MAX_DOCUMENT_BYTES:
        raise ValueError("reference_document_too_large")
    document = json.loads(content)
    candidates = document.get("capabilities") if isinstance(document, dict) else None
    if not isinstance(candidates, list) or len(candidates) != len(_NAMES):
        raise ValueError("unexpected_reference_capabilities")
    publications: dict[str, CapabilityPublication] = {}
    for candidate in candidates:
        definition = CapabilityDefinition.from_publication(rfc8785.dumps(candidate))
        publication = definition.publication()
        publications[publication["contractRef"]["name"]] = publication
    if set(publications) != _NAMES:
        raise ValueError("unexpected_reference_capabilities")
    return publications
