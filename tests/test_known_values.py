"""Only an exact repeat of a successful form check can be skipped."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

import pytest

from mycelial.services import known_values
from mycelial.services.contracts import validate_record
from mycelial.services.known_values import KnownValues, validate_stored
from mycelial.services.settings import ServiceFault


def test_each_type_name_and_value_has_its_own_digest() -> None:
    values: list[Any] = [1, 1.0, True, "1", b"1", None, [1], (1,), {"a": 1}, {"a": True}, {"b": 1}]
    assert len({KnownValues.digest(value) for value in values}) == len(values)
    assert KnownValues.digest({"a": [1, "x"]}) == KnownValues.digest({"a": [1, "x"[:1]]})


def test_a_value_that_is_not_plain_is_never_known() -> None:
    known = KnownValues()
    digest = KnownValues.digest({"id": uuid4()})
    assert digest is None
    known.remember(digest)
    assert not known.known(digest)


def test_the_oldest_digest_leaves_first() -> None:
    known = KnownValues(2)
    for value in (b"1", b"2"):
        known.remember(value)
    assert known.known(b"1")
    known.remember(b"3")
    assert [known.known(value) for value in (b"1", b"2", b"3")] == [True, False, True]


def test_a_stored_record_is_checked_once_and_a_failure_each_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    check = validate_record

    def count(name: str, value: Any) -> None:
        calls.append(name)
        check(name, value)

    monkeypatch.setattr(known_values, "validate_record", count)
    monkeypatch.setattr(known_values, "_RECORDS", KnownValues())
    good = {"name": "example", "version": "1.0.0", "sha256": "0" * 64}
    for _ in range(3):
        validate_stored("DefinitionRef", dict(good))
    assert calls == ["DefinitionRef"]
    for _ in range(2):
        with pytest.raises(ServiceFault):
            validate_stored("DefinitionRef", {**good, "sha256": "x"})
    with pytest.raises(ServiceFault):
        validate_stored("GoalRecord", good)
    assert calls == ["DefinitionRef"] * 3 + ["GoalRecord"]
