"""Replayed quota totals only raise usage; a release never frees restored capacity."""

from __future__ import annotations

import copy
from types import SimpleNamespace
from typing import Literal, cast
from uuid import uuid4

import pytest

from mycelial.services.recovery_accounting_change_types import (
    AccountingChangePlan,
    QuotaAccountingState,
)
from mycelial.services.recovery_journal import AccountingChangeCapsule
from mycelial.services.restore_quota_projection import QuotaReplay
from mycelial.services.restore_records import validate_control_record
from mycelial.services.restore_replay import RecoverySnapshot
from mycelial.services.restore_storage_projection import StorageHolds
from mycelial.services.settings import ServiceFault

AGENT, KNOWN, NEW = (str(uuid4()) for _ in range(3))
STORAGE = {"singleton": True, "control_bytes": 1000, "payload_bytes": 50}
Kind = Literal["storage", "publisher"]


def _change(kind: Kind, subject: str, before: int, after: int) -> AccountingChangeCapsule:
    delta = after - before
    return AccountingChangeCapsule(
        intentHash="a" * 64,
        plan=AccountingChangePlan(
            operation="storage_adjustment" if kind == "storage" else "publisher_adjustment",
            changeId=str(uuid4()),
            subjectId=subject,
            before=QuotaAccountingState(kind=kind, controlBytes=before, payloadBytes=0),
        ),
        after=QuotaAccountingState(
            kind=kind,
            controlBytes=after,
            payloadBytes=0,
            controlCharged=max(delta, 0),
            controlReleased=max(-delta, 0),
        ),
    )


def _replay(capsules: list[AccountingChangeCapsule]) -> tuple[StorageHolds, QuotaReplay]:
    rows = [
        ("storage_usage", STORAGE),
        ("publication_usage", {"principal_id": KNOWN, "control_bytes": 700, "payload_bytes": 9}),
    ]
    snapshot = SimpleNamespace(
        suffix=[
            SimpleNamespace(record=SimpleNamespace(phase="commit", data=value))
            for value in capsules
        ],
        journal=SimpleNamespace(checkpoint=SimpleNamespace(authorityRef=SimpleNamespace(id=AGENT))),
        baseline=SimpleNamespace(
            baseline=SimpleNamespace(iter_records=lambda: iter(copy.deepcopy(rows)))
        ),
    )
    storage = StorageHolds(cast(RecoverySnapshot, snapshot))
    quotas = QuotaReplay(cast(RecoverySnapshot, snapshot), storage)
    return storage, quotas


@pytest.mark.parametrize(("totals", "held"), [((1000, 4000, 1200), 4000), ((900, 400, 300), 1000)])
def test_storage_keeps_the_highest_total(totals: tuple[int, int, int], held: int) -> None:
    first, second, third = totals
    storage, _ = _replay(
        [_change("storage", AGENT, first, second), _change("storage", AGENT, second, third)]
    )
    storage.finish()
    row = storage.project("storage_usage", dict(STORAGE))
    assert (row["control_bytes"], row["payload_bytes"]) == (held, 50)


def test_a_signed_total_and_new_charges_are_not_added_together() -> None:
    storage, _ = _replay([_change("storage", AGENT, 1000, 1512)])
    storage.retain(
        "work_tasks",
        str(uuid4()),
        control=512,
        payload=0,
        observed_control=1512,
        observed_payload=50,
    )
    storage.finish()
    assert storage.project("storage_usage", dict(STORAGE))["control_bytes"] == 1512


def test_publisher_usage_rises_and_a_new_publisher_is_added() -> None:
    _, quotas = _replay(
        [
            _change("publisher", KNOWN, 700, 800),
            _change("publisher", KNOWN, 800, 100),
            _change("publisher", NEW, 0, 256),
        ]
    )
    row = quotas.project(
        "publication_usage", {"principal_id": KNOWN, "control_bytes": 700, "payload_bytes": 9}
    )
    assert (row["control_bytes"], row["payload_bytes"]) == (800, 9)
    [(family, added)] = quotas.additions()
    assert added == {"principal_id": NEW, "control_bytes": 256, "payload_bytes": 0}
    validate_control_record(family, added)


def test_the_total_of_another_authority_is_refused() -> None:
    with pytest.raises(ServiceFault, match="restore_projection_conflict"):
        _replay([_change("storage", NEW, 0, 10)])
