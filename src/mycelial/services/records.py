"""Trusted private principal projections shared by bootstrap and runtime readers."""

from dataclasses import dataclass
from uuid import UUID

from mycelial.identity import PrincipalIdentity


@dataclass(frozen=True)
class PrincipalRegistration:
    """Bind a registered identity to independently provisioned ownership relationships."""

    identity: PrincipalIdentity
    owner_id: UUID | None = None
    agent_id: UUID | None = None
    network_id: UUID | None = None
