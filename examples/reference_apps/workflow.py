"""Install requester checks for the reference collaboration compatibility example.

All application definitions and evidence adapters live outside the framework
core. The operator installs these scripts; no peer chooses executable content.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection

from examples.reference_apps.catalog import SOURCE, TRUSTED_LAUNCH_PROFILE, _install
from examples.reference_apps.contracts import load_reference_contracts
from mycelial.identity.models import AuthenticatedIdentity
from mycelial.policy import definition_reference
from mycelial.services.goal_outcomes import GoalEvidence
from mycelial.services.origins import OriginStore, RegisteredContent
from mycelial.services.settings import ServiceFault
from mycelial.services.validation import ValidationStore


def write_requester_catalog(directory: Path) -> Path:
    """Install unchanged independent validators and the reference goal check."""
    if not directory.is_absolute():
        raise ValueError("install_directory_must_be_absolute")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    handlers = []
    for module, role in (
        ("profile_validator", "result_validator"),
        ("checksum_validator", "result_validator"),
        ("goal_check", "goal_check"),
        ("monitor_check", "goal_check"),
    ):
        content = (SOURCE / (module + ".py")).read_bytes()
        script = directory / (module + ".py")
        _install(script, content)
        registration: dict[str, Any] = {
            "handlerRef": {"name": "reference-" + module, "version": "1", "sha256": "0" * 64},
            "role": role,
            "imageDigest": "sha256:" + hashlib.sha256(content).hexdigest(),
            "launchProfileRef": dict(TRUSTED_LAUNCH_PROFILE),
            "entrypointAlias": "main",
            "inputSchema": {"type": "object"},
            "outputSchema": {"type": "object"},
        }
        registration["handlerRef"] = definition_reference(registration)
        handlers.append({"registration": registration, "script": str(script), "adapters": []})
    path = directory / "requester-workers.json"
    _install(path, json.dumps({"version": 1, "handlers": handlers}, indent=2).encode() + b"\n")
    return path


def goal_definitions(
    check_ref: dict[str, str], *, kind: str = "finite", allow_profile_fallback: bool = False
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Define two independent steps, with exact contracts and no implicit renewal.

    Submit a registered goal input with ``profile`` and ``checksum`` members.
    Each member is that capability's input, containing its retained artifactRef.
    The installed requester adapter supplies disclosure and work-request metadata.
    Satisfaction consumes both pinned validator outcomes through the goal check.
    """
    if kind not in {"finite", "standing"}:
        raise ValueError("invalid_goal_kind")
    goal: dict[str, Any] = {
        "definitionRef": {"name": "reference-" + kind, "version": "1", "sha256": "0" * 64},
        "kind": kind,
        "inputSchema": {
            "type": "object",
            "properties": {"profile": {"type": "object"}, "checksum": {"type": "object"}},
            "required": ["profile", "checksum"],
            "additionalProperties": False,
        },
        "satisfactionCheckRefs": [dict(check_ref)],
    }
    goal["definitionRef"] = definition_reference(goal)
    publications = load_reference_contracts()
    steps = [
        {
            "stepId": step,
            "kind": "capability",
            "capabilityName": name,
            "selectedContractRef": dict(publications[name]["contractRef"]),
            "dependencies": [],
            "inputBindings": [
                {"targetPointer": "", "source": {"kind": "goal_input", "pointer": "/" + step}}
            ],
        }
        for step, name in (("profile", "profile.csv"), ("checksum", "checksum.bytes"))
    ]
    if allow_profile_fallback:
        # The owner explicitly allows bounded discovery for this step. The
        # declining candidate has its own identity; result validation still pins
        # the accepted reference contract and its independent expected output.
        steps[0].pop("selectedContractRef")
    method: dict[str, Any] = {
        "definitionRef": {"name": "reference-method-" + kind, "version": "1", "sha256": "0" * 64},
        "goalTypeRef": goal["definitionRef"],
        "conditionRefs": [],
        "preference": 0,
        "steps": steps,
    }
    method["definitionRef"] = definition_reference(method)
    return goal, method


class ReferenceEvidence:
    """Consume both exact validation bindings through an installed SQL-only adapter.

    Construct this from the records returned by ``ValidationStore.pin`` before
    dispatching either validator. ``refresh`` retains the current facts outside
    the outcome transaction; ``__call__`` rechecks both dependencies inside it.
    Changing a validator/criteria binding requires a new explicitly wired adapter.
    """

    def __init__(
        self,
        validations: ValidationStore,
        owner: AuthenticatedIdentity,
        goal: UUID,
        pins: dict[str, Any],
    ) -> None:
        """Bind only the two intended capabilities to this exact root goal."""
        if set(pins) != {"profile.csv", "checksum.bytes"}:
            raise ServiceFault("reference_validations_required", 403)
        self.validations, self.owner, self.goal = validations, owner, goal
        self.bindings = tuple(
            (name, UUID(pin["validationId"]), pin["bindingSha256"]) for name, pin in pins.items()
        )
        self.sources = tuple(UUID(pin["binding"]["result"]["artifactId"]) for pin in pins.values())
        self.until = min(
            datetime.fromisoformat(pin["binding"]["evidenceDeleteBy"]) for pin in pins.values()
        )
        contracts = load_reference_contracts()
        for name, pin in pins.items():
            if (
                pin["binding"]["contractRef"] != contracts[name]["contractRef"]
                or pin["binding"]["context"]
                != {
                    "kind": "goal",
                    "goalRef": {
                        "agentId": validations.store.settings.instance_id,
                        "goalId": str(goal),
                    },
                }
                or pin["binding"]["executionCompleted"] is not True
                or pin["binding"]["settled"] is not True
            ):
                raise ServiceFault("reference_validation_unbound", 403)
        self.snapshot: RegisteredContent | None = None
        self.value: dict[str, bool] = {}

    def _facts(self, connection: Connection) -> dict[str, bool]:
        facts = {}
        for name, identifier, digest in self.bindings:
            checked = self.validations.step_evidence(connection, identifier, digest)
            facts[name] = checked is not None and checked.application_passed
        return facts

    def refresh(self) -> None:
        """Retain an unchanged fact identity across no-op event/periodic observations."""
        with self.validations.store.pools.ordinary.begin() as connection:
            facts = self._facts(connection)
        if self.snapshot is not None and facts == self.value:
            return
        self.snapshot = OriginStore(self.validations.store).register_derived(
            self.owner,
            uuid4(),
            rfc8785.dumps(facts),
            sources=self.sources,
            classification="internal",
            delete_by=self.until,
            allow_minimal_control=True,
        )
        self.value = facts

    def __call__(self, connection: Connection, goal: UUID) -> GoalEvidence:
        """Refuse stale/missing facts instead of treating completion as satisfaction."""
        if goal != self.goal or self.snapshot is None or self._facts(connection) != self.value:
            raise ServiceFault("goal_evidence_missing", 409)
        reference = dict(
            ownerAgentId=self.validations.store.settings.instance_id,
            artifactId=str(self.snapshot.artifact_id),
            sha256=self.snapshot.origin_ref["sha256"],
        )
        # Both required tasks have settled. Checking their pinned outputs does
        # not establish an independent new planning path or permission to retry.
        return GoalEvidence(dict(self.value), (reference,), self.until, False)
