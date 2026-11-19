"""Run local synthetic incident/inventory design probes without external actions.

The DAGs use the general planner; the incident policy returns require_approval
and never consumes a grant or dispatches an action. The inventory adapter is an
in-memory authoritative fixture with version/CAS and command replay checks.
There are no production endpoints, credentials, device or warehouse adapters.

    python -m examples.reference_apps.probes
"""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from mycelial.planning import HierarchicalPlanner
from mycelial.policy import definition_reference, evaluate_policy, parse_policy_toml
from mycelial.services.settings import ServiceFault


class SyntheticInventory:
    """Own one tiny fixture's authoritative stock/version; callers cannot assert either."""

    def __init__(self) -> None:
        """Start an isolated fixture with four units and a bounded replay ledger."""
        self.available, self.version = 4, 1
        self._commands: dict[UUID, tuple[tuple[int, int], dict[str, Any]]] = {}
        self._lock = threading.Lock()

    def reserve(self, command: UUID, *, expected_version: int, quantity: int) -> dict[str, Any]:
        """Atomically reserve once; changed command intent and stale versions fail closed."""
        if (
            command.version != 4
            or type(expected_version) is not int
            or expected_version < 1
            or type(quantity) is not int
            or not 1 <= quantity <= 4
        ):
            raise ServiceFault("invalid_request", 400)
        intent = (expected_version, quantity)
        with self._lock:
            previous = self._commands.get(command)
            if previous is not None:
                if previous[0] != intent:
                    raise ServiceFault("command_conflict", 409)
                return dict(previous[1])
            if expected_version != self.version:
                raise ServiceFault("version_conflict", 409)
            if quantity > self.available or len(self._commands) >= 8:
                raise ServiceFault("unavailable", 409)
            self.available -= quantity
            self.version += 1
            receipt = {"reservationId": str(command), "version": self.version, "quantity": quantity}
            self._commands[command] = (intent, receipt)
            return dict(receipt)


def probe_method(name: str, sequence: tuple[str, ...]) -> dict[str, Any]:
    """Build an uninstalled method DAG; application evidence gates each dependent step."""
    steps = [
        {
            "stepId": step,
            "kind": "capability",
            "capabilityName": "synthetic." + name + "." + step,
            "dependencies": (
                [{"stepId": sequence[index - 1], "validationRequirement": "application"}]
                if index
                else []
            ),
            "inputBindings": [],
        }
        for index, step in enumerate(sequence)
    ]
    method: dict[str, Any] = {
        "definitionRef": {"name": "probe-" + name, "version": "1", "sha256": "0" * 64},
        "goalTypeRef": {"name": "uninstalled-" + name, "version": "1", "sha256": "0" * 64},
        "conditionRefs": [],
        "preference": 0,
        "steps": steps,
    }
    method["definitionRef"] = definition_reference(method)
    return method


def run_probes() -> dict[str, Any]:
    """Report actual local planner, policy and synthetic reservation outcomes."""
    incident = probe_method("incident", ("gather", "mitigate", "verify"))
    inventory_method = probe_method("inventory", ("read", "reserve", "confirm"))
    graph = HierarchicalPlanner([incident], max_steps=8, max_depth=3).expand(
        incident["definitionRef"], condition=lambda _: "matched"
    )
    policy = parse_policy_toml(
        (Path(__file__).resolve().parents[2] / "docs/contracts/v1/policy-example.toml").read_bytes()
    )
    policy["rules"] = [
        {
            "ruleId": "approve-disruptive-action",
            "operations": ["action.execute"],
            "when": {
                "fact": "/contract/name",
                "op": "eq",
                "valueType": "string",
                "value": "synthetic.incident.mitigate",
            },
            "effect": "require_approval",
            "reasonCode": "owner_review",
        }
    ]
    decision = evaluate_policy(
        policy, "action.execute", {"/contract/name": "synthetic.incident.mitigate"}
    )
    inventory, command = SyntheticInventory(), uuid4()
    reserved = inventory.reserve(command, expected_version=1, quantity=2)
    failures = {}
    for label, identifier, quantity in (
        ("staleAttempt", uuid4(), 1),
        ("changedCommand", command, 1),
    ):
        try:
            inventory.reserve(identifier, expected_version=1, quantity=quantity)
        except ServiceFault as error:
            failures[label] = error.code
    return {
        "incident": {
            "method": incident,
            "initialReady": graph.ready({}),
            "afterEvidence": graph.ready({"gather": "application"}),
            "disruptiveAction": decision.effect,
        },
        "inventory": {
            "method": inventory_method,
            "reserved": reserved,
            "sameCommand": inventory.reserve(command, expected_version=1, quantity=2),
            "available": inventory.available,
            **failures,
        },
    }


if __name__ == "__main__":
    print(json.dumps(run_probes(), sort_keys=True))
