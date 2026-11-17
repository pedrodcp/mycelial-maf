"""Select exact operator-installed contract metadata without loading executable code."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import rfc8785

from mycelial.capabilities import CapabilityDefinition
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import decode_body


@dataclass(frozen=True)
class WorkContract:
    """Keep immutable semantic identity separate from current admission/security state."""

    definition: CapabilityDefinition
    availability: str
    suspended: bool


class WorkContracts:
    """Read a finite operator-owned profile; peer content cannot register contracts or code."""

    def __init__(self, agent: str, path: str | None) -> None:
        """Remain empty/closed without a configured metadata profile; execute no handler."""
        self.agent = agent
        self._entries: dict[tuple[str, str, str], WorkContract] = {}
        if path is None:
            return
        self._load(decode_body(_read_file(Path(path), 4194304, private=False, integrity=True)))

    @classmethod
    def from_body(cls, agent: str, body: Any) -> WorkContracts:
        """Validate an already decoded profile with exactly the startup file rules."""
        contracts = cls(agent, None)
        contracts._load(body)
        return contracts

    def _load(self, body: Any) -> None:
        """Reject malformed, foreign-provider or ambiguous exact contract entries."""
        agent = self.agent
        if (
            not isinstance(body, dict)
            or set(body) != {"version", "capabilities"}
            or type(body["version"]) is not int
            or body["version"] != 1
        ):
            raise ServiceFault("invalid_work_contract_profile")
        entries = body["capabilities"]
        if not isinstance(entries, list) or len(entries) > 64:
            raise ServiceFault("invalid_work_contract_profile")
        names: set[tuple[str, str]] = set()
        for entry in entries:
            if (
                not isinstance(entry, dict)
                or set(entry) != {"publication", "availability", "suspended"}
                or not isinstance(entry["availability"], str)
                or entry["availability"] not in {"available", "draining", "unavailable"}
                or type(entry["suspended"]) is not bool
            ):
                raise ServiceFault("invalid_work_contract_profile")
            definition = CapabilityDefinition.from_publication(rfc8785.dumps(entry["publication"]))
            reference = definition.publication()["contractRef"]
            name = (reference["name"], reference["version"])
            if reference["providerAgentId"] != agent or name in names:
                raise ServiceFault("invalid_work_contract_profile")
            names.add(name)
            self._entries[(*name, reference["sha256"])] = WorkContract(
                definition, entry["availability"], entry["suspended"]
            )

    def select(self, reference: dict[str, Any], *, new: bool) -> WorkContract:
        """Reject substitutions and draining new admission while honoring retained exact pins."""
        entry = self._entries.get((reference["name"], reference["version"], reference["sha256"]))
        if entry is None or reference["providerAgentId"] != self.agent:
            raise ServiceFault("contract_unavailable", 409)
        if entry.suspended:
            raise ServiceFault("security_suspension", 403)
        if new and entry.availability != "available":
            raise ServiceFault("contract_unavailable", 409)
        return entry
