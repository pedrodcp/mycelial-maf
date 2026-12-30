"""Check the gate of a restored agent without a database."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from mycelial.services.migrations.versions.v0105_restore_gate import GATES
from mycelial.services.restore_gate import ENTRY_CLASSES, entry_class, restore_fault
from mycelial.services.restore_records import SUPPORTED_FAMILIES, catalog_families


def _operations() -> dict[str, tuple[str, str]]:
    contract = json.loads(Path("docs/contracts/v1/openapi.json").read_text())
    return {
        operation["operationId"]: (method.upper(), path)
        for path, item in contract["paths"].items()
        for method, operation in item.items()
        if isinstance(operation, dict) and "operationId" in operation
    }


def test_each_entry_names_one_published_operation() -> None:
    operations = _operations()
    expected = {name: restored for name, _, _, restored in ENTRY_CLASSES}
    assert len(expected) == len(ENTRY_CLASSES) and expected.keys() <= operations.keys()
    for name, (method, path) in operations.items():
        concrete = path.replace("{", "").replace("}", "")
        assert entry_class(method, concrete) == expected.get(name), name


def test_reads_of_the_owner_and_stops_have_no_entry_class() -> None:
    for name, (method, path) in _operations().items():
        if path.startswith("/v1/owner/") and (method == "GET" or path.endswith("/commands")):
            assert entry_class(method, path) is None, name
    # A peer uses this operation to cancel a task too, so the database decides.
    assert entry_class("POST", "/v1/agents/a/messages") is None


def test_only_the_two_refusals_of_the_gate_are_named() -> None:
    class Refused(Exception):
        def __init__(self, sqlstate: str | None) -> None:
            self.sqlstate = sqlstate

    for state, code in (
        ("MR001", "restored_identity_held"),
        ("MR002", "restored_operation_not_enabled"),
    ):
        fault = restore_fault(Refused(state))
        assert fault is not None and (fault.code, fault.status) == (code, 409)
    for error in (Refused("40001"), Refused(None), ValueError(), None):
        assert restore_fault(error) is None


def test_an_older_archive_has_no_family_of_held_identities() -> None:
    assert catalog_families("0107_administrator_recovery") == SUPPORTED_FAMILIES
    present = set(catalog_families("0105_restore_gate"))
    assert set(SUPPORTED_FAMILIES) - present == {"administrator_changes"}
    assert present - set(catalog_families("0104_deletion_coverage")) == {"restored_holds"}


@pytest.mark.parametrize(
    "table",
    ("goals", "work_requests", "work_attempts", "worker_jobs", "decision_jobs", "broker_actions"),
)
def test_each_root_of_work_has_a_gate_for_a_new_row(table: str) -> None:
    assert [gate for gate in GATES if gate[0] == table and gate[2] == "INSERT"]
