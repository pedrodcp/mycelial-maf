"""Keep test database memory overrides bounded and preserve the default fixture cap."""

from __future__ import annotations

import pytest

from tools.identity_fixture import DATABASE_MEMORY_VARIABLE, database_memory


def test_database_memory_defaults_to_256_mib(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(DATABASE_MEMORY_VARIABLE, raising=False)
    assert database_memory() == "256m"


@pytest.mark.parametrize(
    ("value", "expected"), [("256", "256m"), ("512", "512m"), ("1024", "1024m")]
)
def test_database_memory_accepts_bounded_override(
    monkeypatch: pytest.MonkeyPatch, value: str, expected: str
) -> None:
    monkeypatch.setenv(DATABASE_MEMORY_VARIABLE, value)
    assert database_memory() == expected


@pytest.mark.parametrize("value", ["0", "2048", "", "512m", "512 --privileged"])
def test_database_memory_rejects_other_values(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv(DATABASE_MEMORY_VARIABLE, value)
    with pytest.raises(ValueError, match=DATABASE_MEMORY_VARIABLE):
        database_memory()
