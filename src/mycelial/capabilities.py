"""Represent immutable capability definitions without loading peer executable code."""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import threading
from dataclasses import dataclass, field
from typing import Any

import rfc8785

from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body

_SCHEMA_SLOT = threading.BoundedSemaphore(1)
_SCHEMA_FIELDS = ("decisionMetadataSchema", "inputSchema", "outputSchema", "supportedConstraints")


@dataclass(frozen=True)
class CapabilityDefinition:
    """Retain canonical contract bytes and return independent publication copies."""

    _canonical: bytes = field(repr=False)
    sha256: str

    @classmethod
    def from_body(cls, content: bytes) -> CapabilityDefinition:
        """Identify the entire semantic body using the approved RFC 8785 profile."""
        body = decode_body(content)
        validate_record("CapabilityBody", body)
        schemas = [body[field] for field in _SCHEMA_FIELDS]
        if any(len(rfc8785.dumps(schema)) > 262144 for schema in schemas):
            raise ServiceFault("payload_too_large", 413)
        if not _SCHEMA_SLOT.acquire(blocking=False):
            raise ServiceFault("rate_limited", 429)
        try:
            # Start a trusted fixed module, with no inherited secret environment or FDs.
            result = subprocess.run(
                [sys.executable, "-I", "-m", "mycelial._schema_check"],
                input=rfc8785.dumps(schemas),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env={},
                timeout=2,
                check=False,
            )
            if result.returncode:
                raise ServiceFault("invalid_request", 400)
        except subprocess.TimeoutExpired:
            raise ServiceFault("invalid_request", 400) from None
        except OSError:
            raise ServiceFault("temporarily_unavailable") from None
        finally:
            _SCHEMA_SLOT.release()
        canonical = rfc8785.dumps(body)
        return cls(canonical, hashlib.sha256(canonical).hexdigest())

    @classmethod
    def from_publication(cls, content: bytes) -> CapabilityDefinition:
        """Reject substitutions between the advertised identity and canonical body."""
        publication = decode_body(content)
        validate_record("CapabilityPublication", publication)
        reference, body = publication["contractRef"], publication["body"]
        if any(reference[field] != body[field] for field in ("providerAgentId", "name", "version")):
            raise ServiceFault("invalid_request", 400)
        definition = cls.from_body(rfc8785.dumps(body))
        if definition.sha256 != reference["sha256"]:
            raise ServiceFault("invalid_request", 400)
        return definition

    def publication(self) -> dict[str, Any]:
        """Build the exact wire envelope without exposing mutable retained state."""
        body = json.loads(self._canonical)
        reference = {field: body[field] for field in ("providerAgentId", "name", "version")}
        reference["sha256"] = self.sha256
        return {"contractRef": reference, "body": body}
