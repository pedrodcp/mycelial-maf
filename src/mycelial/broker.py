"""Pin installed protected operations; external input never configures destinations.

An operator installs reviewed manifests and credential handles. Worker/peer input
selects only an exact installed identity, a permitted path and schema-bound data.
These declarations do not grant job, membership, policy or approval authority.
"""

from __future__ import annotations

import ipaddress
import re
from typing import Any, Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, model_validator

from mycelial.identity._wire import canonical_uri
from mycelial.policy import definition_reference
from mycelial.schema_validation import validate_schemas
from mycelial.services.settings import ServiceFault


class OperationManifest(BaseModel):
    """Describe one owner-installed bounded HTTPS operation without secret values."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)

    name: str = Field(min_length=1, max_length=256)
    version: str = Field(min_length=1, max_length=256)
    origin: str
    method: Literal["GET", "POST", "PUT", "PATCH", "DELETE"]
    path_families: tuple[str, ...] = Field(min_length=1, max_length=16)
    input_schema: dict[str, Any] | bool
    output_schema: dict[str, Any] | bool
    secret_handle: str | None = Field(default=None, pattern=r"^[a-z][a-z0-9_-]{0,63}$")
    retry_safety: Literal["repeat_safe", "conditional", "no_automatic_repeat"]
    retry_conditions: str | None = Field(default=None, max_length=1024)
    private_addresses: tuple[str, ...] = Field(default=(), max_length=16)

    @model_validator(mode="after")
    def valid_manifest(self) -> OperationManifest:
        """Reject URL ambiguity and unsupported schemes before installing authority."""
        if canonical_uri(self.origin) != self.origin or urlsplit(self.origin).path != "/":
            raise ValueError("canonical_https_origin_required")
        for path in self.path_families:
            _path(path)
        for address in self.private_addresses:
            if "%" in address or str(ipaddress.ip_address(address)) != address:
                raise ValueError("canonical_exact_private_address_required")
        if self.retry_safety == "conditional" and not self.retry_conditions:
            raise ValueError("retry_conditions_required")
        return self

    def destination(self, path: str) -> str:
        """Keep selectors inside fixed path families with no query or encoded traversal."""
        _path(path)
        if not any(
            path == family or (family.endswith("/") and path.startswith(family))
            for family in self.path_families
        ):
            raise ServiceFault("destination_forbidden", 403)
        return self.origin.rstrip("/") + path

    def address(self, address: str) -> str:
        """Check every resolved and connected address, including IPv4 embedded in IPv6."""
        try:
            if "%" in address:
                raise ValueError
            parsed = ipaddress.ip_address(address)
            mapped = parsed.ipv4_mapped if isinstance(parsed, ipaddress.IPv6Address) else None
            effective = mapped or parsed
            if effective.is_multicast or effective.is_unspecified:
                raise ValueError
            transitional = isinstance(parsed, ipaddress.IPv6Address) and (
                parsed.sixtofour is not None
                or parsed.teredo is not None
                # Deprecated private range that ``is_global`` still accepts.
                or parsed.is_site_local
            )
            if (not effective.is_global or effective.is_reserved or transitional) and str(
                parsed
            ) not in self.private_addresses:
                raise ValueError
            return str(parsed)
        except ValueError:
            raise ServiceFault("destination_forbidden", 403) from None


class OperationRegistry:
    """Snapshot reviewed manifests so mutable schema inputs cannot widen an operation."""

    def __init__(self, manifests: tuple[OperationManifest, ...]) -> None:
        """Install at most 64 exact definitions; never import extension code or resolve secrets."""
        if not 0 <= len(manifests) <= 64:
            raise ValueError("bounded_installed_operations_required")
        self._definitions: dict[tuple[str, str, str], bytes] = {}
        versions: set[tuple[str, str]] = set()
        for supplied in manifests:
            manifest = OperationManifest.model_validate_json(supplied.model_dump_json())
            validate_schemas([manifest.input_schema, manifest.output_schema])
            reference = definition_reference(manifest.model_dump(mode="json"))
            key = (reference["name"], reference["version"], reference["sha256"])
            version = (reference["name"], reference["version"])
            if version in versions:
                raise ValueError("duplicate_installed_operation")
            versions.add(version)
            self._definitions[key] = manifest.model_dump_json().encode()

    def resolve(self, reference: dict[str, str]) -> OperationManifest:
        """Return a detached schema copy only for an exact installed semantic identity."""
        key = (reference.get("name", ""), reference.get("version", ""), reference.get("sha256", ""))
        content = self._definitions.get(key)
        if content is None or set(reference) != {"name", "version", "sha256"}:
            raise ServiceFault("operation_unavailable", 403)
        return OperationManifest.model_validate_json(content)


def _path(path: str) -> None:
    """Use a deliberately small canonical path profile; parameters stay in JSON."""
    if (
        type(path) is not str
        or len(path) > 2048
        or re.fullmatch(r"/[A-Za-z0-9._~/-]*", path) is None
        or "//" in path
        or any(segment in {".", ".."} for segment in path.split("/"))
    ):
        raise ServiceFault("destination_forbidden", 403)
