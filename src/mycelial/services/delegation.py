"""Enforce accepted-task lineage independently of request IDs and fresh budgets."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from mycelial.services.settings import ServiceFault


@dataclass(frozen=True)
class DelegationBounds:
    """Bind the accepted providers in an original root's recorded ancestry.

    The original goal is depth zero; its first accepted provider is depth one.
    A goal agent may itself provide work, but an accepted provider cannot recur
    in its own descendant chain. Sibling branches may use the same provider.
    """

    providers: tuple[UUID, ...]
    complete_by: datetime
    depth_limit: int

    def check(self, recipient: UUID, complete_by: datetime) -> None:
        """Reject cycles, depth expansion and any extension of the parent's deadline."""
        if recipient in self.providers or len(set(self.providers)) != len(self.providers):
            raise ServiceFault("delegation_cycle", 403)
        if len(self.providers) >= self.depth_limit:
            raise ServiceFault("delegation_depth", 403)
        if complete_by > self.complete_by:
            raise ServiceFault("parent_task_authority_unavailable", 403)


def task_settled(view: dict[str, Any]) -> bool:
    """Require independent local and descendant evidence before releasing shared capacity."""
    if view["cancellation"]["childrenStopState"] not in {"none", "confirmed"}:
        return False
    if view["lifecycle"] in {"completed", "failed"}:
        return view["executionObservation"]["state"] in {"completed", "failed", "stopped"}
    return (
        view["lifecycle"] in {"cancelled", "expired"}
        and view["cancellation"]["state"] == "confirmed"
    )
