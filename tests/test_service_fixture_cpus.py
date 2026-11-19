"""The agent CPU override is opt-in, bounded and fails closed on unexpected values."""

from __future__ import annotations

import pytest

from tools.service_fixture import AGENT_CPUS_VARIABLE, agent_cpus


def test_agent_cpus_defaults_to_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(AGENT_CPUS_VARIABLE, raising=False)
    assert agent_cpus() == "1"


@pytest.mark.parametrize("value", ["1", "2", "4"])
def test_agent_cpus_accepts_bounded_override(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv(AGENT_CPUS_VARIABLE, value)
    assert agent_cpus() == value


@pytest.mark.parametrize("value", ["0", "5", "1.5", "", "2 --privileged"])
def test_agent_cpus_rejects_other_values(monkeypatch: pytest.MonkeyPatch, value: str) -> None:
    monkeypatch.setenv(AGENT_CPUS_VARIABLE, value)
    with pytest.raises(ValueError, match=AGENT_CPUS_VARIABLE):
        agent_cpus()


def test_database_memory_override_is_opt_in_and_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    from tools.identity_fixture import DATABASE_MEMORY_VARIABLE, database_memory

    monkeypatch.delenv(DATABASE_MEMORY_VARIABLE, raising=False)
    assert database_memory() == "256m"
    for value in ("256m", "512m", "1g"):
        monkeypatch.setenv(DATABASE_MEMORY_VARIABLE, value)
        assert database_memory() == value
    for value in ("2g", "", "512m --privileged"):
        monkeypatch.setenv(DATABASE_MEMORY_VARIABLE, value)
        with pytest.raises(ValueError, match=DATABASE_MEMORY_VARIABLE):
            database_memory()
