"""Bound exact discovery filters and non-authoritative, query-bound keyset cursors."""

from __future__ import annotations

import base64
import hashlib
import re
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import parse_qsl, urlencode
from uuid import UUID

import rfc8785

from mycelial.services.settings import ServiceFault
from mycelial.services.wire import PageRequest, decode_body


@dataclass(frozen=True)
class DirectoryFilters:
    """Match exact advertised identities and availability, without executable predicates."""

    agent_id: UUID | None = None
    name: str | None = None
    version: str | None = None
    sha256: str | None = None
    availability: str | None = None

    def __post_init__(self) -> None:
        """Keep every selector finite and reject coercion and database-invalid strings."""
        if self.agent_id is not None and (
            not isinstance(self.agent_id, UUID) or self.agent_id.version != 4
        ):
            raise ServiceFault("invalid_request", 400)
        for value in (self.name, self.version):
            if value is not None and (
                not isinstance(value, str) or not 1 <= len(value) <= 2048 or "\x00" in value
            ):
                raise ServiceFault("invalid_request", 400)
        if self.sha256 is not None and (
            not isinstance(self.sha256, str) or not re.fullmatch(r"[0-9a-f]{64}", self.sha256)
        ):
            raise ServiceFault("invalid_request", 400)
        if self.availability is not None and (
            not isinstance(self.availability, str)
            or self.availability
            not in {
                "available",
                "draining",
                "unavailable",
            }
        ):
            raise ServiceFault("invalid_request", 400)

    def parameters(self) -> dict[str, str]:
        """Serialize only known wire parameter names; these values grant no authority."""
        result = {}
        for key, value in (
            ("agentId", str(self.agent_id) if self.agent_id else None),
            ("name", self.name),
            ("version", self.version),
            ("sha256", self.sha256),
            ("availability", self.availability),
        ):
            if value is not None:
                result[key] = value
        return result

    def record_filter(self) -> dict[str, Any]:
        """Require all capability selectors to match the same advertised reference."""
        result: dict[str, Any] = {}
        reference = {
            key: value
            for key, value in (
                ("name", self.name),
                ("version", self.version),
                ("sha256", self.sha256),
            )
            if value is not None
        }
        if reference:
            result["capabilityRefs"] = [reference]
        if self.availability is not None:
            result["availability"] = self.availability
        return result


@dataclass(frozen=True)
class PageQuery:
    """Share the exact HTTP/SDK pagination rules without interpreting cursors as authority."""

    page: PageRequest = field(default_factory=PageRequest)
    filters: DirectoryFilters = field(default_factory=DirectoryFilters)

    @classmethod
    def parse(cls, content: bytes, *, directory: bool) -> PageQuery:
        """Reject duplicate, unknown, non-UTF8, oversized or unbounded query fields."""
        if len(content) > 4096:
            raise ServiceFault("invalid_request", 400)
        try:
            text = content.decode("ascii")
            if re.search(r"%(?![0-9A-Fa-f]{2})", text):
                raise ValueError
            pairs = parse_qsl(
                text,
                keep_blank_values=True,
                strict_parsing=True,
                encoding="utf-8",
                errors="strict",
                max_num_fields=7,
            )
            values = dict(pairs)
            allowed = {"limit", "cursor"}
            if directory:
                allowed |= {"agentId", "name", "version", "sha256", "availability"}
            if len(values) != len(pairs) or not set(values) <= allowed:
                raise ValueError
            limit = values.get("limit", "25")
            if not re.fullmatch(r"[1-9][0-9]{0,2}", limit):
                raise ValueError
            filters = DirectoryFilters(
                UUID(values["agentId"]) if "agentId" in values else None,
                values.get("name"),
                values.get("version"),
                values.get("sha256"),
                values.get("availability"),
            )
            return cls(PageRequest(int(limit), values.get("cursor")), filters)
        except ValueError, UnicodeError:
            raise ServiceFault("invalid_request", 400) from None

    def query_string(self, *, directory: bool) -> str:
        """Validate SDK-generated selectors using the same public query profile."""
        values = {"limit": str(self.page.limit), **self.filters.parameters()}
        if self.page.cursor is not None:
            values["cursor"] = self.page.cursor
        encoded = urlencode(values)
        self.parse(encoded.encode(), directory=directory)
        return encoded

    def _context(self, principal: UUID, network: UUID, kind: str) -> str:
        return hashlib.sha256(
            rfc8785.dumps(
                {
                    "principalId": str(principal),
                    "networkId": str(network),
                    "kind": kind,
                    "filters": self.filters.parameters(),
                }
            )
        ).hexdigest()

    def after(self, principal: UUID, network: UUID, kind: str) -> UUID:
        """Select a starting key only; recheck current authority on every page."""
        if self.page.cursor is None:
            return UUID(int=0)
        try:
            token = self.page.cursor
            raw = base64.b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True)
            content = decode_body(raw)
            if set(content) != {"after", "context"} or content["context"] != self._context(
                principal, network, kind
            ):
                raise ValueError
            if not isinstance(content["after"], str):
                raise ValueError
            after = UUID(content["after"])
            if str(after) != content["after"] or after.version != 4:
                raise ValueError
            return after
        except ValueError, TypeError, KeyError:
            raise ServiceFault("invalid_request", 400) from None

    def cursor(self, after: UUID, principal: UUID, network: UUID, kind: str) -> str:
        """Produce an opaque continuation bound to caller, network, resource and filters."""
        value = {"after": str(after), "context": self._context(principal, network, kind)}
        return base64.urlsafe_b64encode(rfc8785.dumps(value)).rstrip(b"=").decode()
