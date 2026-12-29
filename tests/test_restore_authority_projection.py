"""Replay of observations and policies keeps denials and never restores permission."""

from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Any, cast
from uuid import uuid4

import pytest

from mycelial.services.recovery_journal import (
    MembershipObservedCapsule,
    PolicyActivationChangedCapsule,
)
from mycelial.services.restore_authority_projection import AuthorityReplay
from mycelial.services.restore_records import validate_control_record
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.settings import ServiceFault

AGENT, OWNER, NETWORK, PEER, ACTOR = (str(uuid4()) for _ in range(5))
CLOCK = "2026-12-29T00:00:00Z"
Rows = list[tuple[str, dict[str, Any]]]
APPROVED = (3, "approved", False, -1, "membership_current")
OUTAGE = (3, "approved", True, -1, "authority_unavailable")
SUSPENDED = (4, "suspended", True, -1, "membership_suspended")


def _state(value: tuple[int, str, bool, int, str] | None) -> dict[str, Any] | None:
    names = ("revision", "state", "blocked", "conflictRevision", "reasonCode")
    return None if value is None else dict(zip(names, value, strict=True))


def _observed(sequence: int, before: Any, after: Any, kind: str = "live") -> Any:
    live = kind == "live"
    return MembershipObservedCapsule.model_validate(
        {
            "changeId": str(uuid4()),
            "agentId": PEER,
            "networkId": NETWORK,
            "sequence": sequence,
            "observationKind": kind,
            "actorPrincipalId": ACTOR if live else None,
            "bodySha256": None,
            "queryId": str(uuid4()) if live else None,
            "observedAt": CLOCK if live else None,
            "before": _state(before),
            "after": _state(after),
            "intentHash": "a" * 64,
            "recordedAt": CLOCK,
        }
    )


def _policy(sequence: int, before: Any, after: Any) -> Any:
    names = ("activationId", "revision", "definitionSha256", "state")
    return PolicyActivationChangedCapsule.model_validate(
        {
            "changeId": str(uuid4()),
            "agentId": AGENT,
            "sequence": sequence,
            "slot": "policy",
            "actorPrincipalId": ACTOR,
            "commandId": str(uuid4()),
            "bodySha256": "b" * 64,
            "before": None if before is None else dict(zip(names, before, strict=True)),
            "after": dict(zip(names, after, strict=True)),
            "intentHash": "a" * 64,
            "recordedAt": CLOCK,
        }
    )


def _observation(value: tuple[int, str, bool, int, str]) -> tuple[str, dict[str, Any]]:
    revision, state, blocked, conflict, _ = value
    return "membership_observations", {
        "agent_id": PEER,
        "revision": revision,
        "state": state,
        "blocked": blocked,
        "checked_at": "2026-12-28T00:00:00+00:00",
        "active": True,
        "conflict_revision": conflict,
        "logical_bytes": 512,
    }


def _slot(activation: tuple[str, int, str, str]) -> Rows:
    identifier, revision, sha256, state = activation
    record = {
        "activationId": identifier,
        "agentId": AGENT,
        "ownerId": OWNER,
        "kind": "policy",
        "definitionRef": {"name": "rules", "version": "1", "sha256": sha256},
        "revision": revision,
        "state": state,
        "activatedByPrincipalId": ACTOR,
        "activatedAt": "2026-12-01T00:00:00Z",
        "changedAt": "2026-12-01T00:00:00Z",
    }
    return [
        ("activation_slots", {"slot": "policy", "revision": revision, "activation_id": identifier}),
        ("definition_activations", {"activation_id": identifier, "record": record}),
    ]


def _definition(sha256: str) -> tuple[str, dict[str, Any]]:
    return "definitions", {
        "name": "rules",
        "version": "2",
        "sha256": sha256,
        "kind": "policy",
        "body_id": str(uuid4()),
    }


def _replay(capsules: list[Any], rows: Rows, kind: str = "agent") -> tuple[AuthorityReplay, Rows]:
    instance = {"instance_id": AGENT, "owner_id": OWNER, "network_id": NETWORK}
    source: Rows = [("instance", instance), *rows]
    snapshot = SimpleNamespace(
        suffix=[
            SimpleNamespace(record=SimpleNamespace(phase="commit", data=value))
            for value in capsules
        ],
        journal=SimpleNamespace(
            checkpoint=SimpleNamespace(authorityRef=SimpleNamespace(kind=kind, id=AGENT))
        ),
        baseline=SimpleNamespace(
            baseline=SimpleNamespace(iter_records=lambda: iter(copy.deepcopy(source)))
        ),
    )
    replay = AuthorityReplay(cast(RecoverySnapshot, snapshot))
    result = [(family, replay.project(family, copy.deepcopy(row))) for family, row in rows]
    result.extend(replay.additions())
    for family, row in result:
        validate_control_record(family, row)
    return replay, result


def test_observations_apply_the_latest_denial_and_keep_the_older_check_clock() -> None:
    capsules = [
        _observed(2, OUTAGE, SUSPENDED),
        _observed(1, APPROVED, OUTAGE, "unavailable"),
    ]
    for present in (APPROVED, OUTAGE, SUSPENDED):
        replay, [(_, row)] = _replay(capsules, [_observation(present)])
        assert (row["revision"], row["state"], row["blocked"]) == (4, "suspended", True)
        assert row["checked_at"] == "2026-12-28T00:00:00+00:00" and replay.deferred_count == 0


def test_a_block_in_the_baseline_survives_a_replayed_approval() -> None:
    _, [(_, row)] = _replay([_observed(1, OUTAGE, APPROVED)], [_observation(OUTAGE)])
    assert row["blocked"] is True


def test_an_uncaptured_later_denial_stays_and_a_weaker_state_is_refused() -> None:
    removed = (5, "removed", True, -1, "membership_removed")
    capsules = [_observed(1, APPROVED, SUSPENDED)]
    _, [(_, row)] = _replay(capsules, [_observation(removed)])
    assert (row["revision"], row["state"]) == (5, "removed")
    for weaker in (
        (2, "requested", True, -1, ""),
        (5, "approved", False, -1, ""),
    ):
        with pytest.raises(ServiceFault, match="restore_projection_conflict"):
            _replay(capsules, [_observation(weaker)])


def test_a_new_observation_starts_blocked_and_a_missing_row_is_not_invented() -> None:
    replay, [(family, row)] = _replay([_observed(1, None, APPROVED)], [])
    assert family == "membership_observations" and row["blocked"] is True
    assert row["checked_at"] is None and row["active"] is False and replay.deferred_count == 0
    replay, rows = _replay([_observed(2, APPROVED, SUSPENDED)], [])
    assert rows == [] and replay.deferred_count == 1


def test_broken_chains_and_other_authorities_are_refused() -> None:
    first = _observed(1, None, APPROVED)
    for capsules in (
        [first, _observed(3, APPROVED, SUSPENDED)],
        [first, _observed(2, OUTAGE, SUSPENDED)],
        [first.model_copy(update={"networkId": str(uuid4())})],
    ):
        with pytest.raises(ServiceFault, match="restore_projection_conflict"):
            _replay(capsules, [])
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([first], [], kind="network")


OLD, NEW, LAST = ((str(uuid4()), n, d * 64, "active") for n, d in ((1, "1"), (2, "2"), (3, "3")))
REVOKED = (str(uuid4()), 3, "2" * 64, "revoked")


def _activations(rows: Rows) -> dict[str, str]:
    return {
        row["activation_id"]: row["record"]["state"]
        for family, row in rows
        if family == "definition_activations"
    }


def _current(rows: Rows) -> tuple[int, str]:
    (row,) = (row for family, row in rows if family == "activation_slots")
    return row["revision"], row["activation_id"]


def test_policy_replacement_and_revocation_end_the_old_activation() -> None:
    capsules = [_policy(1, OLD, NEW), _policy(2, NEW, REVOKED)]
    replay, rows = _replay(capsules, [*_slot(OLD), _definition("2" * 64)])
    assert _activations(rows) == {OLD[0]: "superseded", NEW[0]: "revoked", REVOKED[0]: "revoked"}
    assert _current(rows) == (3, REVOKED[0]) and replay.deferred_count == 0


def test_an_unknown_replacement_still_ends_the_old_policy() -> None:
    replay, rows = _replay([_policy(1, OLD, NEW)], _slot(OLD))
    assert _activations(rows) == {OLD[0]: "superseded"}
    assert _current(rows) == (2, OLD[0]) and replay.deferred_count == 1


def test_a_change_already_in_the_baseline_is_applied_once() -> None:
    baseline = [*_slot(NEW), _definition("3" * 64)]
    _, rows = _replay([_policy(1, OLD, NEW), _policy(2, NEW, LAST)], baseline)
    assert _activations(rows) == {NEW[0]: "superseded", LAST[0]: "active"}
    _, rows = _replay([_policy(1, OLD, NEW)], baseline)
    assert rows == baseline


def test_first_activation_is_added_and_an_uncaptured_revocation_stays() -> None:
    first = _policy(1, None, OLD)
    _, rows = _replay([first], [_definition("1" * 64)])
    assert _current(rows) == (1, OLD[0]) and _activations(rows) == {OLD[0]: "active"}
    later = (str(uuid4()), 2, "1" * 64, "revoked")
    _, rows = _replay([first], _slot(later))
    assert rows == _slot(later)
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([first], _slot(NEW))
