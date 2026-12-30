"""A successor continues the epoch only with new keys and without giving usage back."""

from __future__ import annotations

import base64
from types import SimpleNamespace
from typing import Any, cast, get_args
from uuid import uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from pydantic import ValidationError
from sqlalchemy import Connection

from mycelial.services.recovery_accounting_change_types import (
    AccountingChangePlan,
    QuotaAccountingState,
)
from mycelial.services.recovery_journal import (
    AccountingChangeIntent,
    AuthorityRef,
    ClientProfile,
    EpochSealData,
    OperatorRegistry,
    Scope,
)
from mycelial.services.restore_successor_link import (
    ReplacedKey,
    SuccessorProducers,
    _open_quota,
    _require_restored,
    _require_unenrolled,
    replace_producer_keys,
)
from mycelial.services.settings import ServiceFault

AUTHORITY = str(uuid4())
FAMILIES = ["membership_observations", "policy_activations"]


def _public() -> str:
    key = Ed25519PrivateKey.generate().public_key()
    return base64.b64encode(key.public_bytes_raw()).decode()


def _source(name: str, uid: int, **changes: Any) -> dict[str, Any]:
    return {
        "serviceId": str(uuid4()),
        "uid": uid,
        "keyId": name,
        "publicKey": _public(),
        "role": "producer",
        "scopes": sorted(get_args(Scope)),
        "state": "active",
        "revocationFamilies": FAMILIES,
    } | changes


def _registry(*sources: dict[str, Any]) -> OperatorRegistry:
    def key(name: str) -> dict[str, str]:
        return {"keyId": name, "publicKey": _public(), "state": "active"}

    reader = _source("reader-1", 9, role="reader")
    del reader["revocationFamilies"]
    return OperatorRegistry.model_validate(
        {
            "version": 1,
            "registryRevision": 4,
            "authorities": [
                {
                    "authorityRef": {"kind": "agent", "id": AUTHORITY},
                    "streamId": str(uuid4()),
                    "activeEpoch": 1,
                    "recordKeys": [key("record-1")],
                    "checkpointKeys": [key("checkpoint-1")],
                    "sources": [*sources, reader],
                    "minimumCheckpointRevision": 0,
                    "minimumHeadSequence": 0,
                    "minimumHeadHash": "0" * 64,
                }
            ],
        }
    )


# The proposal of the next epoch: the active epoch is one more than that of the baseline.
BASELINE = cast(
    Any,
    SimpleNamespace(
        manifest=SimpleNamespace(
            authorityRef=AuthorityRef(kind="agent", id=AUTHORITY),
            epoch=0,
            headSequence=12,
            headHash="b" * 64,
        )
    ),
)


def _profile(source: dict[str, Any], key: str) -> ClientProfile:
    return ClientProfile.model_construct(serviceId=source["serviceId"], keyId=key)


def test_each_old_key_ends_and_its_replacement_gets_no_new_right() -> None:
    service, person = _source("service-1", 5), _source("person-1", 6, scopes=["deletion"])
    del person["revocationFamilies"]
    registry = _registry(service, person)
    keys = [
        ReplacedKey("service-1", "service-2", _public(), 15),
        ReplacedKey("person-1", "person-2", _public(), 16),
    ]
    producers = SuccessorProducers(
        _profile(service, "service-2"), retention_operator=_profile(person, "person-2")
    )
    revised = replace_producer_keys(registry, BASELINE, keys, producers)
    sources = {value.keyId: value for value in revised.authorities[0].sources}
    assert {name: value.state for name, value in sources.items()} == {
        "service-1": "revoked",
        "service-2": "active",
        "person-1": "revoked",
        "person-2": "active",
        "reader-1": "active",
    }
    for old, new, uid in (("service-1", "service-2", 15), ("person-1", "person-2", 16)):
        assert sources[new].scopes == sources[old].scopes
        assert sources[new].serviceId == sources[old].serviceId
        assert (sources[new].uid, sources[new].publicKey != sources[old].publicKey) == (uid, True)

    def refused(some: list[ReplacedKey], named: SuccessorProducers) -> None:
        with pytest.raises(ServiceFault, match="^successor_producer_mismatch$"):
            replace_producer_keys(registry, BASELINE, some, named)

    refused(keys[:1], producers)
    refused([*keys, keys[0]], producers)
    refused([keys[0], ReplacedKey("reader-1", "reader-2", _public(), 9)], producers)
    # A profile with the old key, or an active producer without a profile, is refused.
    refused(keys, SuccessorProducers(_profile(service, "service-1"), producers.retention_operator))
    refused(keys, SuccessorProducers(producers.journal))
    # The service must never have the key of a person.
    refused(keys, SuccessorProducers(producers.journal, _profile(service, "service-2")))
    # The key of the lost agent can never come back under another name.
    with pytest.raises(ValidationError):
        replace_producer_keys(
            registry,
            BASELINE,
            [ReplacedKey("service-1", "service-2", service["publicKey"], 15), keys[1]],
            producers,
        )


@pytest.mark.parametrize("change", [*get_args(Scope), "families"])
def test_a_service_without_one_scope_is_refused_before_the_epoch_opens(change: str) -> None:
    scopes = sorted(set(get_args(Scope)) - {change})
    changes: dict[str, Any] = {"scopes": scopes, "revocationFamilies": FAMILIES}
    if change in {"revocation", "families"}:
        changes["revocationFamilies"] = []
    source = _source("service-1", 5, **changes)
    with pytest.raises(ServiceFault, match="^successor_scope_missing$"):
        replace_producer_keys(
            _registry(source),
            BASELINE,
            [ReplacedKey("service-1", "service-2", _public(), 15)],
            SuccessorProducers(_profile(source, "service-2")),
        )


class _Rows:
    """Answer each statement with one fixed row."""

    def __init__(self, row: tuple[Any, ...] | None) -> None:
        self.row = row

    def execute(self, *_: object) -> _Rows:
        return self

    def one_or_none(self) -> tuple[Any, ...] | None:
        return self.row

    def scalar_one_or_none(self) -> Any:
        return None if self.row is None else self.row[0]

    def scalar_one(self) -> bool:
        return self.row is not None


def _connection(row: tuple[Any, ...] | None) -> Connection:
    return cast(Connection, _Rows(row))


def _signed(phase: str, name: str, epoch: int, data: Any) -> Any:
    record = SimpleNamespace(phase=phase, transactionId=name, epoch=epoch, data=data)
    return SimpleNamespace(record=record, recordHash=name[0] * 64)


def _charge(name: str, *, epoch: int = 2, kind: str = "storage") -> Any:
    before = QuotaAccountingState(kind=cast(Any, kind), controlBytes=10, payloadBytes=20)
    plan = AccountingChangePlan.model_construct(before=before, subjectId=str(uuid4()))
    return _signed("intent", name, epoch, AccountingChangeIntent.model_construct(plan=plan))


def _evidence(*records: Any) -> Any:
    return SimpleNamespace(records=records, checkpoint=SimpleNamespace(epoch=2))


@pytest.mark.parametrize("kind", ["storage", "publisher"])
def test_only_the_open_charge_of_the_closing_epoch_is_ended(kind: str) -> None:
    seal = _signed("control", "s", 1, EpochSealData.model_construct(abortedIntents=["c" * 64]))
    records = [
        _charge("a", epoch=1, kind=kind),
        _signed("commit", "a", 1, None),
        _charge("c", epoch=1, kind=kind),
        seal,
        _signed("intent", "f", 2, None),
    ]
    assert _open_quota(_connection((10, 20)), _evidence(*records)) == ()
    records.append(_charge("d", kind=kind))
    assert _open_quota(_connection((10, 20)), _evidence(*records)) == ("d" * 64,)
    for usage in ((9, 20), (10, 19), None):
        with pytest.raises(ServiceFault, match="^successor_usage_below_custody$"):
            _open_quota(_connection(usage), _evidence(*records))
    # Custody can end an intent only in the epoch that has it.
    with pytest.raises(ServiceFault, match="^successor_quota_unresolved$"):
        _open_quota(_connection((10, 20)), _evidence(_charge("e", epoch=1, kind=kind)))


def test_only_a_filled_and_unused_successor_of_the_exact_head_is_accepted() -> None:
    _require_restored(_connection((0, 12, "b" * 64)), BASELINE)
    with pytest.raises(ServiceFault, match="^successor_not_prepared$"):
        _require_restored(_connection(None), BASELINE)
    for state in ((1, 12, "b" * 64), (0, 11, "b" * 64), (0, 12, "c" * 64)):
        with pytest.raises(ServiceFault, match="^successor_head_changed$"):
            _require_restored(_connection(state), BASELINE)
    tables = {"recovery_capture_enrollment": {"profile_sha256": "text"}, "goals": {}}
    _require_unenrolled(_connection(None), tables)
    with pytest.raises(ServiceFault, match="^successor_already_active$"):
        _require_unenrolled(_connection((1,)), tables)
