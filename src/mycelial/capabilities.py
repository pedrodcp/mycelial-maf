"""Represent immutable capability definitions without loading peer executable code."""

from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import threading
from dataclasses import dataclass, field
from typing import Any, Literal, NotRequired, TypedDict, cast

import rfc8785

from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.wire import decode_body

_SCHEMA_SLOT = threading.BoundedSemaphore(1)
_SCHEMA_FIELDS = ("decisionMetadataSchema", "inputSchema", "outputSchema", "supportedConstraints")


class ContractReference(TypedDict):
    """Name one provider's immutable semantic contract without carrying executable code."""

    providerAgentId: str
    name: str
    version: str
    sha256: str


class RetrySafety(TypedDict):
    """Declare repetition consequences independently of the owner's permission to retry."""

    mode: Literal["repeat_safe", "conditional", "no_automatic_repeat"]
    conditions: NotRequired[str]


class CapabilityBody(TypedDict):
    """Describe application schemas and semantics under an exact capability identity."""

    providerAgentId: str
    name: str
    version: str
    description: str
    lastUpdatedAt: str
    decisionMetadataSchema: dict[str, Any] | bool
    inputSchema: dict[str, Any] | bool
    outputSchema: dict[str, Any] | bool
    supportedConstraints: dict[str, Any] | bool
    retrySafety: RetrySafety


class CapabilityPublication(TypedDict):
    """Bind the advertised reference to its complete validated semantic body."""

    contractRef: ContractReference
    body: CapabilityBody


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
        metadata = {key: value for key, value in body.items() if key not in _SCHEMA_FIELDS}
        if len(rfc8785.dumps(metadata)) > 65536:
            raise ServiceFault("payload_too_large", 413)
        if any(len(rfc8785.dumps(schema)) > 262144 for schema in schemas):
            raise ServiceFault("payload_too_large", 413)
        if not _SCHEMA_SLOT.acquire(blocking=False):
            raise ServiceFault("rate_limited", 429)
        try:
            # Disable user/CWD imports and bytecode writes. The only environment
            # setting selects libc allocation, making Linux RLIMIT_AS effective.
            # No caller environment, credential or executable module name is passed.
            result = subprocess.run(
                [sys.executable, "-B", "-s", "-P", "-m", "mycelial._schema_check"],
                input=rfc8785.dumps(schemas),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env={"PYTHONMALLOC": "malloc"},
                timeout=5,
                check=False,
            )
            if result.returncode in {-9, -24, 2}:
                raise ServiceFault("rate_limited", 429)
            if result.returncode:
                raise ServiceFault("invalid_request", 400)
        except subprocess.TimeoutExpired:
            raise ServiceFault("rate_limited", 429) from None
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

    def publication(self) -> CapabilityPublication:
        """Build the exact wire envelope without exposing mutable retained state."""
        body = cast(CapabilityBody, json.loads(self._canonical))
        reference: ContractReference = {
            "providerAgentId": body["providerAgentId"],
            "name": body["name"],
            "version": body["version"],
            "sha256": self.sha256,
        }
        return {"contractRef": reference, "body": body}
