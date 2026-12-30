"""Refuse work that an agent rebuilt from a restore is not permitted to do yet.

The database decides: a trigger on each root table reads the operator's enablement in the
transaction that writes. The entry check here refuses early, before a custody record or a
remote call. An agent that was never restored has no gate.
"""

from __future__ import annotations

import re
from typing import Literal

from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError

from mycelial.services.settings import ServiceFault

RestoredClass = Literal[
    "configure", "goals", "exchange", "execute", "disclose", "delegate", "external"
]
_FAULTS = {
    "MR001": "restored_identity_held",
    "MR002": "restored_operation_not_enabled",
}
_AGENT = r"/v1/agents/[^/]+"
_OWNER = r"/v1/owner/agents/[^/]+"
# Operations that need an open class at the entry. The others only read the owner's own
# records, stop or deny work, or start work that a trigger checks. ``receiveMessage`` is one
# of these: it also brings the cancellation of a task.
ENTRY_CLASSES: tuple[tuple[str, str, str, RestoredClass], ...] = (
    ("registerDefinition", "POST", rf"{_OWNER}/definitions", "configure"),
    ("activateDefinition", "POST", rf"{_OWNER}/activations", "configure"),
    ("submitGoal", "POST", rf"{_OWNER}/goals", "goals"),
    ("ingestOwnerEvent", "POST", rf"{_OWNER}/events", "exchange"),
    ("declareArtifactOwner", "POST", rf"{_OWNER}/artifacts", "goals"),
    ("uploadArtifactOwner", "PUT", rf"{_OWNER}/artifacts/[^/]+/content", "goals"),
    ("ingestEvent", "POST", rf"{_AGENT}/events", "exchange"),
    ("declareArtifactPeer", "POST", rf"{_AGENT}/artifacts", "exchange"),
    ("uploadArtifactPeer", "PUT", rf"{_AGENT}/artifacts/[^/]+/content", "exchange"),
    ("readArtifactPeer", "GET", rf"{_AGENT}/artifacts/[^/]+", "exchange"),
    ("downloadArtifactPeer", "GET", rf"{_AGENT}/artifacts/[^/]+/content", "exchange"),
    ("offerDisclosure", "POST", rf"{_AGENT}/disclosure-offers", "exchange"),
    ("requestDisclosure", "POST", rf"{_AGENT}/disclosures", "disclose"),
    ("claimDisclosure", "POST", rf"{_AGENT}/disclosures/claims", "disclose"),
    ("readDisclosure", "GET", rf"{_AGENT}/disclosures/[^/]+", "disclose"),
    ("claimConfiguration", "POST", rf"{_AGENT}/configuration-claims", "disclose"),
    ("allocateUnit", "POST", rf"{_AGENT}/allocations", "delegate"),
    ("claimUnit", "POST", rf"{_AGENT}/allocations/claims", "delegate"),
)
_ENTRIES = tuple(
    (method, re.compile(path), restored) for _, method, path, restored in ENTRY_CLASSES
)


def entry_class(method: str, path: str) -> RestoredClass | None:
    """Return the class that one operation needs before any of its own steps."""
    for expected, pattern, restored in _ENTRIES:
        if method == expected and pattern.fullmatch(path):
            return restored
    return None


def restore_fault(error: BaseException | None) -> ServiceFault | None:
    """Name a refusal of the gate; every other database failure keeps its own handling."""
    code = _FAULTS.get(str(getattr(error, "sqlstate", None)))
    return ServiceFault(code, 409) if code is not None else None


def require_restored_class(connection: Connection, restored: RestoredClass) -> None:
    """Hold the class open for this transaction, or refuse it."""
    try:
        connection.execute(
            text("SELECT control.require_restored_class(:class)"), {"class": restored}
        )
    except DBAPIError as error:
        fault = restore_fault(error.orig)
        if fault is None:
            raise
        raise fault from None


def close_restored_class(connection: Connection, restored: RestoredClass) -> bool:
    """Close a class at run time. No runtime path can open one."""
    return bool(
        connection.execute(
            text("SELECT control.close_restored_class(:class)"), {"class": restored}
        ).scalar_one()
    )
