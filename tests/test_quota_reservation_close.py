"""A quota change closes only a reservation whose SQL transaction has ended."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

import pytest
from sqlalchemy import Connection

from mycelial.services import recovery_accounting_changes
from mycelial.services.recovery_accounting_change_types import (
    AccountingChangePlan,
    QuotaAccountingState,
)
from mycelial.services.recovery_accounting_changes import AccountingCapture
from mycelial.services.recovery_journal import (
    AccountingChangeCapsule,
    AccountingChangeIntent,
    AppendReceipt,
    TransactionState,
    accounting_change_binding,
    accounting_change_entity,
    authority_completion_hash,
)
from mycelial.services.recovery_journal_custodian import JournalCustodian
from mycelial.services.recovery_quota_accounting import MAX_QUOTA_ATTEMPTS, quota_attempts
from mycelial.services.settings import ServiceFault

INSTANCE = uuid4()
BEFORE = QuotaAccountingState(kind="storage", controlBytes=500, payloadBytes=9)


class _Custody:
    """Hold the open and complete reservations of one producer, as the custodian does."""

    def __init__(self) -> None:
        self.open: dict[str, TransactionState] = {}
        self.done: dict[str, tuple[TransactionState, AccountingChangeCapsule]] = {}
        self.foreign = False

    def __call__(self, _: object, *, deadline: float) -> _Custody:
        return self

    def __enter__(self) -> _Custody:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def reserve_accounting_change(self, intent: AccountingChangeIntent) -> AppendReceipt:
        key = intent.transactionId
        if key in self.done:
            raise ServiceFault("journal_conflict", 409)
        if key not in self.open:
            owners = {
                cast(AccountingChangePlan, state.accountingPlan).ownerOperationId
                for state in self.open.values()
            }
            if self.foreign or owners - {intent.plan.ownerOperationId}:
                raise ServiceFault("journal_capture_pending")
            receipt = AppendReceipt.model_construct(transactionId=key, recordHash="a" * 64)
            self.open[key] = TransactionState.model_construct(
                state="pending",
                intentReceipt=receipt,
                terminalReceipt=None,
                accountingPlan=intent.plan,
            )
        return self.open[key].intentReceipt

    def read_open_quota(self) -> TransactionState:
        for state in self.open.values():
            return state
        raise ServiceFault("journal_not_found", 404)

    def read_transaction(self, key: str) -> TransactionState:
        if key in self.done:
            return self.done[key][0]
        if key in self.open:
            return self.open[key]
        raise ServiceFault("journal_not_found", 404)

    def commit_intent(self, receipt: AppendReceipt, capsule: AccountingChangeCapsule) -> None:
        state = self.open.pop(receipt.transactionId)
        terminal = AppendReceipt.model_construct(
            transactionId=receipt.transactionId,
            completionSha256=authority_completion_hash(capsule),
        )
        self.done[receipt.transactionId] = (
            TransactionState.model_construct(
                state="committed",
                intentReceipt=receipt,
                terminalReceipt=terminal,
                accountingPlan=state.accountingPlan,
            ),
            capsule,
        )


def _transaction(change: str) -> str:
    return str(uuid5(NAMESPACE_URL, change))


def _intent(*, proposal: QuotaAccountingState | None = None) -> AccountingChangeIntent:
    plan = AccountingChangePlan(
        operation="storage_adjustment",
        changeId=str(uuid4()),
        subjectId=str(INSTANCE),
        requestSha256=None,
        ownerOperationId=str(uuid4()),
        before=BEFORE,
        proposal=proposal,
    )
    return AccountingChangeIntent(
        transactionId=_transaction(plan.changeId),
        bindingSha256=accounting_change_binding(plan),
        scopes=["accounting"],
        entities=[accounting_change_entity(plan)],
        plan=plan,
    )


@pytest.fixture
def custody(monkeypatch: pytest.MonkeyPatch) -> _Custody:
    held = _Custody()
    monkeypatch.setattr(recovery_accounting_changes, "JournalClient", held)
    return held


def _reserve(
    intent: AccountingChangeIntent, *, relay: bool = False, gap: bool = False
) -> tuple[AccountingChangePlan, AppendReceipt]:
    log: list[str] = []

    def execute(statement: object, _: object = None) -> Any:
        sql = " ".join(str(statement).split())
        log.append(sql)
        if "recovery_accounting_gaps" in sql or "recovery_accounting_changes" in sql:
            assert "storage_usage FOR UPDATE" in log[0], "read SQL only under the storage lock"
        found = gap if "recovery_accounting_gaps" in sql else relay
        return SimpleNamespace(scalar_one=lambda: found)

    capture = AccountingCapture(cast(Any, SimpleNamespace()))
    profile = SimpleNamespace(
        path="profile",
        transaction=lambda plan: _transaction(plan.changeId),
        transaction_of=_transaction,
    )
    connection = cast(Connection, SimpleNamespace(execute=execute))
    return capture._reserve(connection, cast(Any, profile), intent, 5.0, mandatory=False)


def test_the_next_change_closes_the_reservation_and_the_retry_uses_a_new_identity(
    custody: _Custody,
) -> None:
    first, second = _intent(), _intent()
    _reserve(first)

    assert _reserve(second)[0] == second.plan

    capsule = custody.done[first.transactionId][1]
    assert isinstance(capsule.after, QuotaAccountingState) and capsule.after.closed
    assert (capsule.after.controlBytes, capsule.after.payloadBytes) == (500, 9)
    # The first operation returns, and finds its reservation closed.
    del custody.open[second.transactionId]
    plan, receipt = _reserve(first)
    assert UUID(plan.changeId) == quota_attempts(UUID(first.plan.changeId))[1]
    assert receipt.transactionId == _transaction(plan.changeId)
    # Its next exact retry joins the same open reservation.
    assert _reserve(first) == (plan, receipt)


@pytest.mark.parametrize("reason", ["relay", "gap", "retention", "other_producer"])
def test_a_reservation_that_can_still_complete_stays_open(custody: _Custody, reason: str) -> None:
    proposal = BEFORE.model_copy(update={"controlBytes": 501, "controlCharged": 1})
    first = _intent(proposal=proposal if reason == "retention" else None)
    if reason == "other_producer":
        custody.foreign = True
    else:
        _reserve(first)
    with pytest.raises(ServiceFault, match="^journal_capture_pending$"):
        _reserve(_intent(), relay=reason == "relay", gap=reason == "gap")
    assert not custody.done
    assert list(custody.open) == ([] if reason == "other_producer" else [first.transactionId])


def test_a_charge_has_a_fixed_number_of_identities(custody: _Custody) -> None:
    first = _intent()
    for _ in range(MAX_QUOTA_ATTEMPTS):
        _reserve(first)
        other = _intent()
        _reserve(other)
        del custody.open[other.transactionId]
    with pytest.raises(ServiceFault, match="^journal_capacity_exceeded$"):
        _reserve(first)


def test_the_custodian_shows_a_producer_only_its_own_open_reservation() -> None:
    service, other, key = str(uuid4()), str(uuid4()), "key"
    intent = _intent()
    receipt = AppendReceipt.model_construct(
        phase="intent", transactionId=intent.transactionId, bindingSha256=intent.bindingSha256
    )
    entry = SimpleNamespace(
        receipt=receipt,
        signed=SimpleNamespace(
            record=SimpleNamespace(
                data=intent,
                scopes=["accounting"],
                producerServiceId=service,
                producerKeyId=key,
            )
        ),
    )
    ledger = SimpleNamespace(
        transactions={intent.transactionId: SimpleNamespace(intent=entry, terminal=None)},
        pending_quota={intent.transactionId: (service, key, intent.plan.ownerOperationId)},
    )

    def read(service_id: str, key_id: str) -> TransactionState:
        source = SimpleNamespace(
            serviceId=service_id, keyId=key_id, role="producer", scopes=["accounting"]
        )
        return JournalCustodian._open_quota(
            cast(Any, SimpleNamespace(_owner=JournalCustodian._owner)),
            cast(Any, source),
            cast(Any, ledger),
        )

    assert read(service, key).accountingPlan == intent.plan
    for service_id, key_id in ((other, key), (service, "other")):
        with pytest.raises(ServiceFault, match="^journal_not_found$"):
            read(service_id, key_id)
