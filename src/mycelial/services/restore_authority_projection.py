"""Replay membership observations and policy activations as passive denials.

A replayed observation can add a denial or a later revision. It never removes a
block, because only a fresh live check can permit work again. A replaced policy
is never active again, also when the body of its replacement is unknown.
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from typing import Any

from mycelial.services.recovery_journal import (
    MembershipObservationState,
    MembershipObservedCapsule,
    PolicyActivationChangedCapsule,
    PolicyActivationState,
)
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

AUTHORITY_CAPSULE_TYPES = (MembershipObservedCapsule, PolicyActivationChangedCapsule)
_SLOTS = ("limits", "policy")


def _conflict() -> ServiceFault:
    return ServiceFault("restore_projection_conflict", 409)


def _require_chain[T: (MembershipObservedCapsule, PolicyActivationChangedCapsule)](
    history: list[T],
) -> None:
    """Require each change to start at the exact result of the one before it."""
    history.sort(key=lambda capsule: capsule.sequence)
    for previous, current in zip(history, history[1:], strict=False):
        if current.sequence != previous.sequence + 1 or current.before != previous.after:
            raise _conflict()


def _floor(state: MembershipObservationState) -> tuple[int, str, bool, int]:
    # The baseline classifies the reason code as source-only, so it cannot match.
    return state.revision, state.state, state.blocked, state.conflictRevision


class AuthorityReplay:
    """Prepare validated authority chains before acquiring target SQL locks."""

    def __init__(self, snapshot: RecoverySnapshot) -> None:
        """Join committed suffix chains to the exact rows of the fenced baseline."""
        self.deferred_count = 0
        self._replaced: dict[tuple[str, str], dict[str, Any]] = {}
        self._added: list[tuple[str, dict[str, Any]]] = []
        self._deadline = time.monotonic() + 300
        members: dict[str, list[MembershipObservedCapsule]] = {}
        policies: dict[str, list[PolicyActivationChangedCapsule]] = {}
        for signed in snapshot.suffix:
            self._guard()
            capsule = signed.record.data
            if signed.record.phase != "commit":
                continue
            if isinstance(capsule, MembershipObservedCapsule):
                members.setdefault(capsule.agentId, []).append(capsule)
            elif isinstance(capsule, PolicyActivationChangedCapsule):
                policies.setdefault(capsule.slot, []).append(capsule)
        if not members and not policies:
            return
        authority = snapshot.journal.checkpoint.authorityRef
        if authority.kind != "agent":
            raise _conflict()
        for observed in members.values():
            _require_chain(observed)
        for changed in policies.values():
            _require_chain(changed)
            if any(capsule.agentId != authority.id for capsule in changed):
                raise _conflict()

        rows: dict[str, dict[str, dict[str, Any]]] = {
            "instance": {},
            "membership_observations": {},
            "activation_slots": {},
            "definition_activations": {},
            "definitions": {},
        }
        keys = {
            "instance": "instance_id",
            "membership_observations": "agent_id",
            "activation_slots": "slot",
            "definition_activations": "activation_id",
            "definitions": "sha256",
        }
        for family, row in snapshot.baseline.baseline.iter_records():
            self._guard()
            if family in rows:
                rows[family][row[keys[family]]] = row
        instance = rows["instance"].get(authority.id)
        if instance is None or any(
            capsule.networkId != instance["network_id"]
            for history in members.values()
            for capsule in history
        ):
            raise _conflict()
        for agent in sorted(members):
            self._observe(agent, members[agent], rows["membership_observations"].get(agent))
        for slot in _SLOTS:
            if slot in policies:
                self._activate(slot, policies[slot], rows, instance["owner_id"])

    def _guard(self) -> None:
        if time.monotonic() >= self._deadline:
            raise ServiceFault("restore_projection_limit")

    def _observe(
        self, agent: str, history: list[MembershipObservedCapsule], row: dict[str, Any] | None
    ) -> None:
        first, after = history[0].before, history[-1].after
        if row is None:
            if first is not None:
                # The row existed before this history. Do not invent it.
                self.deferred_count += len(history)
                return
            row = {
                "agent_id": agent,
                "checked_at": None,
                "active": False,
                "logical_bytes": 512,
                "blocked": True,
            }
            self._added.append(("membership_observations", row))
        else:
            present = (row["revision"], row["state"], row["blocked"], row["conflict_revision"])
            chain = {_floor(capsule.after) for capsule in history}
            if first is not None:
                chain.add(_floor(first))
            if present not in chain:
                # A mandatory denial can commit after the last captured change
                # while custody is away. Keep it when it is not weaker.
                if (
                    row["blocked"]
                    and row["revision"] >= after.revision
                    and row["conflict_revision"] >= after.conflictRevision
                    and (row["state"] == "removed" or after.state != "removed")
                ):
                    return
                raise _conflict()
            self._replaced["membership_observations", agent] = row
        # An uncaptured denial can equal an earlier state of this chain. A block
        # in the baseline therefore stays, whatever the later history says.
        row.update(
            revision=after.revision,
            state=after.state,
            blocked=row["blocked"] or after.blocked,
            conflict_revision=after.conflictRevision,
        )

    def _activate(
        self,
        slot: str,
        history: list[PolicyActivationChangedCapsule],
        rows: dict[str, dict[str, dict[str, Any]]],
        owner: str,
    ) -> None:
        row = rows["activation_slots"].get(slot)
        known: dict[str, Any] | None = None
        present: PolicyActivationState | None = None
        if row is not None:
            retained = rows["definition_activations"].get(row["activation_id"])
            if retained is None or retained["record"]["kind"] != slot:
                raise _conflict()
            known = retained["record"]
            present = PolicyActivationState(
                activationId=row["activation_id"],
                revision=row["revision"],
                definitionSha256=known["definitionRef"]["sha256"],
                state=known["state"],
            )
            if present.revision > history[-1].after.revision:
                # Only a mandatory revocation commits without custody.
                if present.state != "revoked":
                    raise _conflict()
                return
            self._replaced["definition_activations", present.activationId] = retained
        elif history[0].before is not None:
            self.deferred_count += len(history)
            return
        anchored = row is None
        for capsule in history:
            self._guard()
            if not anchored:
                if present == capsule.after:
                    anchored = True
                    continue
                if present != capsule.before:
                    # The baseline can already hold earlier changes of the chain.
                    continue
                anchored = True
            known = self._replace(slot, capsule, known, rows["definitions"], owner)
        if not anchored:
            raise _conflict()
        if known is None:
            return
        if row is None:
            row = {"slot": slot}
            self._added.append(("activation_slots", row))
        else:
            self._replaced["activation_slots", slot] = row
        # Without a known replacement the slot keeps the old, ended activation.
        row.update(revision=history[-1].after.revision, activation_id=known["activationId"])

    def _replace(
        self,
        slot: str,
        capsule: PolicyActivationChangedCapsule,
        known: dict[str, Any] | None,
        definitions: dict[str, dict[str, Any]],
        owner: str,
    ) -> dict[str, Any] | None:
        """End the earlier activation, then record its replacement when it is known."""
        after, reference = capsule.after, None
        if known is not None:
            if known["state"] == "active":
                known.update(
                    state="revoked" if after.state == "revoked" else "superseded",
                    changedAt=capsule.recordedAt,
                )
            if known["definitionRef"]["sha256"] == after.definitionSha256:
                reference = known["definitionRef"]
        definition = definitions.get(after.definitionSha256)
        if reference is None and definition is not None and definition["kind"] == slot:
            reference = {name: definition[name] for name in ("name", "version", "sha256")}
        if reference is None:
            self.deferred_count += 1
            return known
        record = {
            "activationId": after.activationId,
            "agentId": capsule.agentId,
            "ownerId": owner,
            "kind": slot,
            "definitionRef": dict(reference),
            "revision": after.revision,
            "state": after.state,
            "activatedByPrincipalId": capsule.actorPrincipalId,
            "activatedAt": capsule.recordedAt,
            "changedAt": capsule.recordedAt,
        }
        self._added.append(
            ("definition_activations", {"activation_id": after.activationId, "record": record})
        )
        return record

    def project(self, family: str, row: dict[str, Any]) -> dict[str, Any]:
        """Return the replayed control row; it grants no live authority."""
        key = {
            "membership_observations": "agent_id",
            "activation_slots": "slot",
            "definition_activations": "activation_id",
        }.get(family)
        return row if key is None else self._replaced.get((family, row[key]), row)

    def additions(self) -> Iterable[tuple[str, dict[str, Any]]]:
        """Return rows that the source created after the fenced baseline."""
        return iter(self._added)
