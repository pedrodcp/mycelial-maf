"""Replay exact network-owned membership revisions into passive quarantine controls.

A signed approval is historical evidence, never current membership authority.
Unknown changes remain unresolved; command/event history and complete source
coverage still need separate reconciliation before any affected work can resume.
"""

from __future__ import annotations

import hashlib
import time
from typing import Any

import rfc8785

from mycelial.services.recovery_journal import MembershipChangedCapsule
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault


def _conflict() -> ServiceFault:
    return ServiceFault("restore_projection_conflict", 409)


def _digest(record: dict[str, Any]) -> str:
    return hashlib.sha256(rfc8785.dumps(record)).hexdigest()


def _after(capsule: MembershipChangedCapsule, network: str) -> dict[str, Any]:
    """Recreate the frozen source control DTO and authenticate its full observed hash."""
    record = {
        "networkId": network,
        "agentId": capsule.agentId,
        "ownerId": capsule.ownerId,
        "principalId": capsule.memberPrincipalId,
        "state": capsule.afterState,
        "revision": capsule.afterRevision,
        "changedAt": capsule.changedAt,
        "changedByPrincipalId": capsule.actorPrincipalId,
    }
    if _digest(record) != capsule.afterRecordSha256:
        raise _conflict()
    return record


class MembershipReplay:
    """Prepare validated revision chains before acquiring target SQL locks."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Join committed suffix chains to an exact baseline before/after state."""
        self._updates: dict[str, dict[str, Any]] = {}
        self.deferred_count = 0
        deadline = time.monotonic() + 300

        def guard() -> None:
            if time.monotonic() >= deadline:
                raise ServiceFault("restore_projection_limit")

        histories: dict[str, list[MembershipChangedCapsule]] = {}
        for signed in snapshot.suffix:
            guard()
            capsule = signed.record.data
            if signed.record.phase == "commit" and isinstance(capsule, MembershipChangedCapsule):
                histories.setdefault(capsule.agentId, []).append(capsule)
        if not histories:
            return
        authority = snapshot.journal.checkpoint.authorityRef
        if authority.kind != "network":
            raise _conflict()
        for history in histories.values():
            previous = None
            for capsule in history:
                guard()
                _after(capsule, authority.id)
                if previous is not None and (
                    capsule.beforeRevision != previous.afterRevision
                    or capsule.beforeState != previous.afterState
                    or capsule.beforeChangedAt != previous.changedAt
                    or capsule.beforeRecordSha256 != previous.afterRecordSha256
                    or capsule.ownerId != previous.ownerId
                    or capsule.memberPrincipalId != previous.memberPrincipalId
                ):
                    raise _conflict()
                previous = capsule
        for family, row in snapshot.baseline.baseline.iter_records():
            guard()
            if family != "memberships" or row["agent_id"] not in histories:
                continue
            agent = row["agent_id"]
            first = histories[agent][0]
            member = row["record"]
            if (
                row["network_id"] != authority.id
                or row["owner_id"] != first.ownerId
                or row["principal_id"] != first.memberPrincipalId
                or member["networkId"] != row["network_id"]
                or member["agentId"] != agent
                or member["ownerId"] != row["owner_id"]
                or member["principalId"] != row["principal_id"]
                or member["revision"] != row["revision"]
                or member["state"] != row["state"]
                or len(rfc8785.dumps(member)) != row["logical_bytes"]
            ):
                raise _conflict()
            anchored = False
            for capsule in histories[agent]:
                guard()
                if row["revision"] > capsule.afterRevision:
                    # A baseline may already embody earlier suffix terminals.
                    # Its exact body must still anchor a state later in this
                    # authenticated contiguous chain; revision alone is no proof.
                    continue
                if row["revision"] == capsule.afterRevision:
                    if _digest(row["record"]) != capsule.afterRecordSha256:
                        raise _conflict()
                elif row["revision"] == capsule.beforeRevision:
                    if (
                        _digest(row["record"]) != capsule.beforeRecordSha256
                        or row["state"] != capsule.beforeState
                        or row["record"]["changedAt"] != capsule.beforeChangedAt
                    ):
                        raise _conflict()
                    member = _after(capsule, authority.id)
                    row.update(
                        record=member,
                        state=capsule.afterState,
                        revision=capsule.afterRevision,
                        logical_bytes=len(rfc8785.dumps(member)),
                    )
                else:
                    raise _conflict()
                anchored = True
            if not anchored:
                raise _conflict()
            self._updates[agent] = row
        # Management evidence does not establish an absent enrollment's history.
        # Keep those terminals retained/deferred rather than inventing the row.
        self.deferred_count = sum(
            len(history) for agent, history in histories.items() if agent not in self._updates
        )

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Return only confirmed membership controls; this grants no live authority."""
        if family == "memberships":
            return self._updates.get(row["agent_id"], row)
        return row
