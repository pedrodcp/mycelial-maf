"""Bounded verification of child stop relays under the parent task lock (ticket 60).

The relays here carry real signatures. PostgreSQL timing at the subject bound is
covered by ``tests/integration/test_child_stop_proofs_postgres.py``.
"""

from __future__ import annotations

import copy
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID, uuid4

import pytest

from mycelial.services import recovery_child_changes as child_module
from mycelial.services.cancellation import TaskCancellation
from mycelial.services.recovery_child_changes import MAX_HISTORY_SUBJECTS, ChildCapture
from mycelial.services.recovery_journal import (
    AppendReceipt,
    ClientProfile,
    protected_json,
    verify_append_receipt,
)
from mycelial.services.settings import ServiceFault
from tools.child_relay_fixture import ChildRelayFixture


@dataclass
class _Rows:
    rows: list[Any]

    def mappings(self) -> _Rows:
        return self

    def one(self) -> Any:
        return self.rows[0]

    def one_or_none(self) -> Any:
        return self.rows[0] if self.rows else None

    def __iter__(self) -> Iterator[Any]:
        return iter(self.rows)


@dataclass
class _Source:
    """Answer the fixed owner queries from in-memory rows and count them."""

    settings: Any
    attempts: list[dict[str, Any]] = field(default_factory=list)
    relays: dict[UUID, dict[str, Any]] = field(default_factory=dict)
    withheld: set[UUID] = field(default_factory=set)
    statements: list[str] = field(default_factory=list)
    open: int = 0

    @contextmanager
    def begin(self) -> Iterator[_Source]:
        self.open += 1
        try:
            yield self
        finally:
            self.open -= 1

    def execute(self, statement: Any, parameters: dict[str, Any] | None = None) -> _Rows:
        sql = str(statement)
        values = parameters or {}
        self.statements.append(sql)
        if "FROM control.instance" in sql:
            s = self.settings
            return _Rows([(s.kind, s.instance_id, s.owner_id, s.network_id, "runtime")])
        if "recovery_child_changes_enrollment" in sql:
            return _Rows([])
        if "FROM control.work_attempts" in sql:
            return _Rows(self.attempts[: values["limit"]])
        if "recovery_relay_tombstones s" in sql:
            return _Rows([])  # No attempt in these cases has a marker (ticket 62).
        if "recovery_child_changes c" in sql:
            wanted = [UUID(value) for value in values["subjects"]]
            # A gap or a pending change removes the subject from the result.
            return _Rows(
                [copy.deepcopy(self.relays[key]) for key in wanted if key not in self.withheld]
            )
        raise AssertionError(sql)


@dataclass
class _Case:
    source: _Source
    capture: ChildCapture
    cancellation: TaskCancellation
    parent: dict[str, Any]
    calls: dict[str, int]

    def state(self) -> str:
        """Aggregate as an owner does while it holds the parent task lock."""
        with self.source.begin() as connection:
            self.cancellation.children_state(cast(Any, connection), self.parent)
        return str(self.parent["record"]["cancellation"]["childrenStopState"])

    def reset(self) -> None:
        self.calls.update(profile=0, signature=0, signature_in_transaction=0)
        self.source.statements.clear()


def _case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, children: int) -> _Case:
    agent = str(uuid4())
    relays = ChildRelayFixture.create(tmp_path, agent)
    settings = SimpleNamespace(
        kind="agent",
        instance_id=agent,
        owner_id=str(uuid4()),
        network_id=str(uuid4()),
        recovery_journal_profile=str(relays.path),
    )
    source = _Source(settings)
    store = SimpleNamespace(settings=settings, pools=SimpleNamespace(control=source))
    capture = ChildCapture(cast(Any, store))
    store.child = capture
    with source.begin() as connection:
        digest = capture._profile(cast(Any, connection)).digest
    parent = {
        "task_id": uuid4(),
        "record": {"cancellation": {"state": "requested", "childrenStopState": "none"}},
    }
    for _ in range(children):
        action = uuid4()
        source.attempts.append({"action_id": action, "child_state": "finished"})
        source.relays[action] = relays.finished(
            cast(UUID, parent["task_id"]), action, profile_sha256=digest
        )
    calls = {"profile": 0, "signature": 0, "signature_in_transaction": 0}
    load, verify = protected_json, verify_append_receipt

    def counted_load(path: Path, limit: int) -> dict[str, Any]:
        calls["profile"] += 1
        return load(path, limit)

    def counted_verify(profile: ClientProfile, receipt: AppendReceipt) -> None:
        calls["signature"] += 1
        calls["signature_in_transaction"] += int(source.open > 0)
        verify(profile, receipt)

    monkeypatch.setattr(child_module, "protected_json", counted_load)
    monkeypatch.setattr(child_module, "verify_append_receipt", counted_verify)
    work = SimpleNamespace(store=store)
    case = _Case(source, capture, TaskCancellation(cast(Any, work)), parent, calls)
    case.reset()
    return case


def test_one_profile_load_and_one_relay_query_cover_every_child(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case(tmp_path, monkeypatch, 40)
    assert case.state() == "confirmed"
    assert case.calls["profile"] == 1
    relay_queries = [sql for sql in case.source.statements if "recovery_child_changes c" in sql]
    assert len(relay_queries) == 1
    # Without an earlier check, both receipts of every child are verified here.
    assert case.calls["signature"] == 80


def test_signatures_verified_before_the_lock_are_not_repeated_under_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case(tmp_path, monkeypatch, 12)
    case.cancellation.verify_children(cast(UUID, case.parent["task_id"]))
    # The first check runs with no transaction open, so it can hold no lock.
    assert case.calls["signature"] == 24
    assert case.calls["signature_in_transaction"] == 0
    case.reset()
    assert case.state() == "confirmed"
    assert case.calls["signature"] == 0
    # The rows and the profile are still read again under the lock.
    assert case.calls["profile"] == 1
    assert any("recovery_child_changes c" in sql for sql in case.source.statements)


@pytest.mark.parametrize("column", ["capsule", "intent_receipt", "terminal_receipt"])
def test_a_row_changed_after_the_early_check_is_verified_again_and_denied(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, column: str
) -> None:
    case = _case(tmp_path, monkeypatch, 3)
    case.cancellation.verify_children(cast(UUID, case.parent["task_id"]))
    assert case.state() == "confirmed"
    row = case.source.relays[case.source.attempts[1]["action_id"]]
    if column == "capsule":
        row[column]["after"]["providerSha256"] = "e" * 64
    else:
        row[column]["recordHash"] = "e" * 64
    assert case.state() == "unconfirmed"
    # A failed check is not remembered as a success, nor as a lasting denial.
    assert case.state() == "unconfirmed"


def test_a_changed_profile_never_reuses_an_earlier_proof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case(tmp_path, monkeypatch, 3)
    assert case.state() == "confirmed"
    # Another custody key: the retained relays no longer authenticate.
    path = Path(case.source.settings.recovery_journal_profile)
    path.unlink()
    ChildRelayFixture.create(tmp_path, case.source.settings.instance_id)
    assert case.state() == "unconfirmed"


def test_one_pending_or_gapped_child_keeps_the_parent_unconfirmed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case(tmp_path, monkeypatch, 5)
    assert case.state() == "confirmed"
    case.source.withheld.add(case.source.attempts[-1]["action_id"])
    assert case.state() == "unconfirmed"


def test_the_subject_bound_denies_before_any_relay_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = _case(tmp_path, monkeypatch, 0)
    case.source.attempts = [
        {"action_id": uuid4(), "child_state": "finished"} for _ in range(MAX_HISTORY_SUBJECTS + 1)
    ]
    assert case.state() == "unconfirmed"
    case.cancellation.verify_children(cast(UUID, case.parent["task_id"]))
    assert not case.calls["profile"] and not case.calls["signature"]
    with (
        case.source.begin() as connection,
        pytest.raises(ServiceFault, match="^journal_capacity_exceeded$"),
    ):
        case.capture.delegation_rows(
            cast(Any, connection), [row["action_id"] for row in case.source.attempts]
        )


def test_remembered_proofs_are_bounded_and_eviction_only_costs_another_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(child_module, "MAX_PROVEN_DELEGATIONS", 4)
    case = _case(tmp_path, monkeypatch, 6)
    assert case.state() == "confirmed"
    assert len(case.capture._proven) == 4
    case.reset()
    assert case.state() == "confirmed"
    assert case.calls["signature"] > 0
