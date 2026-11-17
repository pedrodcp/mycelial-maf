"""Plan controlled capability upgrades from operator-owned installation files.

A controlled upgrade (spec C4, Q6 "Migrations, upgrade and recovery procedures")
drains every binding whose implementation may change, withdraws it from new
directory discovery, waits until work already bound to it settles, and only then
lets an operator activate the replacement. This module computes those steps; it
executes no handler code and changes no database state.

Security constraints:

- The dependency manifest must describe every installed handler. An incomplete
  manifest or a change naming an unknown dependency cannot bound the blast radius,
  so planning fails closed rather than guessing.
- Planning only restricts availability. A suspended contract stays suspended and
  is never republished, so security restrictions take precedence over upgrades.
- Accepted tasks keep their pinned exact contract terms; a drained entry stays
  installed so retained exact pins continue under their original contract.
"""

from __future__ import annotations

import copy
import hashlib
import re
from dataclasses import dataclass
from typing import Any

import rfc8785
from sqlalchemy import Engine, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.policy import definition_reference
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault
from mycelial.services.work_contracts import WorkContracts

# One typed identifier per dependency; printable ASCII without spaces keeps plan
# records and operator output unambiguous.
_DEPENDENCY = re.compile(r"(image|library|handler|runtime):[\x21-\x7e]{1,255}")
_MAXIMUM_ENTRIES = 64


@dataclass(frozen=True)
class UpgradeChange:
    """Name the installed dependencies an operator is about to replace.

    Identifiers are typed strings such as ``library:<name>``, ``image:sha256:<hex>``
    or ``handler:<handler sha256>``. ``runtime`` marks a runtime-wide incompatible
    change, which drains the whole agent.
    """

    dependencies: frozenset[str]
    runtime: bool = False


@dataclass(frozen=True)
class DrainPlan:
    """Return the drained profile, directory publication and durable plan record."""

    profile: dict[str, Any]
    publication: dict[str, Any]
    record: dict[str, Any]


def _sha256(value: Any) -> str:
    """Fingerprint a JSON value by its RFC 8785 canonical bytes."""
    return hashlib.sha256(rfc8785.dumps(value)).hexdigest()


def _handler_dependencies(
    registration: dict[str, Any], declared: dict[str, list[str]]
) -> frozenset[str]:
    """Combine declared shared dependencies with the handler's intrinsic identities."""
    handler = registration["handlerRef"]["sha256"]
    return frozenset(
        {*declared[handler], f"handler:{handler}", f"image:{registration['imageDigest']}"}
    )


def _reference_key(reference: dict[str, str]) -> tuple[str, str]:
    """Order and index exact references by their name/version pair."""
    return reference["name"], reference["version"]


def _require_handler_envelope(body: Any, fault: str) -> list[Any]:
    """Accept only a version-1 ``handlers`` envelope within the entry bound."""
    if (
        not isinstance(body, dict)
        or set(body) != {"version", "handlers"}
        or type(body["version"]) is not int
        or body["version"] != 1
        or not isinstance(body["handlers"], list)
        or len(body["handlers"]) > _MAXIMUM_ENTRIES
    ):
        raise ServiceFault(fault, 400)
    return body["handlers"]


def _has_valid_dependencies(dependencies: Any) -> bool:
    """Require a bounded list of distinct typed dependency identifiers."""
    if not isinstance(dependencies, list) or len(dependencies) > _MAXIMUM_ENTRIES:
        return False
    if not all(isinstance(item, str) and _DEPENDENCY.fullmatch(item) for item in dependencies):
        return False
    return len(set(dependencies)) == len(dependencies)


def _manifest_dependencies(manifest: Any) -> dict[str, list[str]]:
    """Validate the operator manifest and map each handler digest to its dependencies."""
    entries = _require_handler_envelope(manifest, "invalid_dependency_manifest")
    declared: dict[str, list[str]] = {}
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"handlerRef", "dependencies"}:
            raise ServiceFault("invalid_dependency_manifest", 400)
        dependencies = entry["dependencies"]
        try:
            validate_record("DefinitionRef", entry["handlerRef"])
        except ServiceFault:
            raise ServiceFault("invalid_dependency_manifest", 400) from None
        if not _has_valid_dependencies(dependencies) or entry["handlerRef"]["sha256"] in declared:
            raise ServiceFault("invalid_dependency_manifest", 400)
        declared[entry["handlerRef"]["sha256"]] = list(dependencies)
    return declared


def _catalog_registrations(catalog: Any) -> list[dict[str, Any]]:
    """Validate installed handler identities without loading or hashing executable files."""
    registrations: list[dict[str, Any]] = []
    for entry in _require_handler_envelope(catalog, "invalid_worker_catalog"):
        if not isinstance(entry, dict) or "registration" not in entry:
            raise ServiceFault("invalid_worker_catalog", 400)
        registration = entry["registration"]
        validate_record("HandlerRegistration", registration)
        if registration["handlerRef"] != definition_reference(registration):
            raise ServiceFault("invalid_worker_catalog", 400)
        registrations.append(registration)
    if len({item["handlerRef"]["sha256"] for item in registrations}) != len(registrations):
        raise ServiceFault("invalid_worker_catalog", 400)
    return registrations


def _contract_profile(contracts: Any) -> None:
    """Apply the runtime's own profile rules, including one provider per profile."""
    try:
        entries = contracts["capabilities"]
        agent = entries[0]["publication"]["contractRef"]["providerAgentId"] if entries else ""
    except KeyError, IndexError, TypeError:
        raise ServiceFault("invalid_work_contract_profile", 400) from None
    WorkContracts.from_body(str(agent), contracts)


def _installation(catalog: Any, manifest: Any) -> tuple[list[dict[str, Any]], dict[str, list[str]]]:
    """Validate a catalog and require its manifest to describe exactly those handlers."""
    registrations = _catalog_registrations(catalog)
    declared = _manifest_dependencies(manifest)
    if set(declared) != {item["handlerRef"]["sha256"] for item in registrations}:
        raise ServiceFault("dependency_manifest_incomplete", 400)
    return registrations, declared


def plan_drain(
    contracts: dict[str, Any],
    catalog: dict[str, Any],
    manifest: dict[str, Any],
    change: UpgradeChange,
) -> DrainPlan:
    """Drain every contract and handler whose dependency set intersects the change.

    The manifest must cover exactly the installed handlers, and every changed
    dependency must be used by at least one of them. Otherwise the blast radius is
    unknown; the operator must use a runtime-wide drain instead.
    """
    _contract_profile(contracts)
    registrations, declared = _installation(catalog, manifest)
    if not all(_DEPENDENCY.fullmatch(item) for item in change.dependencies):
        raise ServiceFault("unknown_upgrade_dependency", 400)
    known = frozenset().union(*(_handler_dependencies(item, declared) for item in registrations))
    if not change.runtime and (not change.dependencies or change.dependencies - known):
        raise ServiceFault("unknown_upgrade_dependency", 400)
    affected = [
        registration
        for registration in registrations
        if change.runtime or _handler_dependencies(registration, declared) & change.dependencies
    ]
    affected_contracts = {
        registration["capabilityRef"]["sha256"]
        for registration in affected
        if registration["role"] == "capability"
    }
    profile = copy.deepcopy(contracts)
    drained: list[dict[str, str]] = []
    remaining: list[dict[str, str]] = []
    for entry in profile["capabilities"]:
        reference = entry["publication"]["contractRef"]
        if change.runtime or reference["sha256"] in affected_contracts:
            if entry["availability"] == "available":
                entry["availability"] = "draining"
            drained.append(dict(reference))
        elif entry["availability"] == "available" and not entry["suspended"]:
            remaining.append(dict(reference))
    drained.sort(key=_reference_key)
    remaining.sort(key=_reference_key)
    handlers = sorted(
        (dict(registration["handlerRef"]) for registration in affected), key=_reference_key
    )
    publication = {
        "capabilityRefs": remaining,
        "availability": "available" if remaining and not change.runtime else "draining",
    }
    record = {
        "version": 1,
        "change": {"dependencies": sorted(change.dependencies), "runtime": change.runtime},
        "sourceProfileSha256": _sha256(contracts),
        "drainedProfileSha256": _sha256(profile),
        "drainedContracts": drained,
        "drainedHandlers": handlers,
    }
    return DrainPlan(profile, publication, record)


@dataclass(frozen=True)
class Settlement:
    """Count original work still bound to drained contracts or handlers, by family."""

    unsettled: dict[str, int]

    @property
    def settled(self) -> bool:
        """Report settled only when every observed family has no remaining binding."""
        return all(count == 0 for count in self.unsettled.values())


@dataclass(frozen=True)
class ActivationPlan:
    """Return the replacement profile and the directory publication that restores it."""

    profile: dict[str, Any]
    publication: dict[str, Any]


# Each query counts one family of original work that may still execute, continue
# or report under a drained exact binding. Contract identity is matched by JSON
# equality on the complete exact reference, never on a name alone.
_SETTLEMENT_QUERIES = {
    "pendingRequests": (
        "SELECT count(*) FROM control.work_requests WHERE decision->>'decision'='pending' "
        "AND terms->'capabilityRef' = ANY(CAST(:contracts AS jsonb[]))"
    ),
    "openTasks": (
        "SELECT count(*) FROM control.work_tasks WHERE record->>'lifecycle'='open' "
        "AND record->'acceptedTerms'->'capabilityRef' = ANY(CAST(:contracts AS jsonb[]))"
    ),
    # An active session may still be running even after its task closed; only
    # observed stopping settles it, so terminal task state alone is not enough.
    "activeWorkerSessions": (
        "SELECT count(*) FROM control.worker_jobs j JOIN control.work_tasks t "
        "ON t.task_id=j.task_id WHERE j.session_active "
        "AND t.record->'acceptedTerms'->'capabilityRef' = ANY(CAST(:contracts AS jsonb[]))"
    ),
    # A retained unconsumed checkpoint can still be continued explicitly.
    "unconsumedCheckpoints": (
        "SELECT count(*) FROM control.worker_checkpoints c JOIN control.work_tasks t "
        "ON t.task_id=c.task_id WHERE NOT c.consumed AND c.delete_by>now() "
        "AND t.record->'acceptedTerms'->'capabilityRef' = ANY(CAST(:contracts AS jsonb[]))"
    ),
    # A requester validation pins its validator handler until its authority ends,
    # even between attempts. Counting until then may over-count a finished
    # validation; it never treats a still-usable pin as settled.
    "pinnedValidations": (
        "SELECT count(*) FROM payload.result_validations WHERE "
        "record->'binding'->'validatorRef' = ANY(CAST(:handlers AS jsonb[])) "
        "AND CAST(record->'binding'->>'authorityEndsAt' AS timestamptz)>now()"
    ),
    # Methods, validators and checks run as decision jobs pinned to a handler.
    "runningDecisionJobs": (
        "SELECT count(*) FROM control.decision_jobs WHERE occupied "
        "AND job->'handlerRef' = ANY(CAST(:handlers AS jsonb[]))"
    ),
}


def observe_settlement(engine: Engine, record: dict[str, Any]) -> Settlement:
    """Count unsettled original work in one read-only snapshot of the agent database.

    Use the agent's runtime (or a read-only operator) credential. A storage fault
    is reported as unavailable, never as settled.
    """
    parameters = {
        "contracts": [rfc8785.dumps(item).decode() for item in record["drainedContracts"]],
        "handlers": [rfc8785.dumps(item).decode() for item in record["drainedHandlers"]],
    }
    try:
        with engine.begin() as connection:
            connection.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
            return Settlement(
                {
                    family: int(connection.execute(text(query), parameters).scalar_one())
                    for family, query in _SETTLEMENT_QUERIES.items()
                }
            )
    except SQLAlchemyError:
        raise ServiceFault("storage_unavailable") from None


def accepted_versions(engine: Engine) -> dict[tuple[str, str], str]:
    """Read the first digest the provider ever accepted under each name/version."""
    try:
        with engine.begin() as connection:
            connection.execute(text("SET TRANSACTION READ ONLY"))
            rows = connection.execute(
                text("SELECT name,version,sha256 FROM control.work_contracts")
            ).all()
    except SQLAlchemyError:
        raise ServiceFault("storage_unavailable") from None
    return {(row[0], row[1]): row[2] for row in rows}


_PLAN_KEYS = {
    "version",
    "change",
    "sourceProfileSha256",
    "drainedProfileSha256",
    "drainedContracts",
    "drainedHandlers",
}
_SHA256 = re.compile(r"[0-9a-f]{64}")


def validate_plan_record(record: Any) -> None:
    """Accept only a bounded plan record naming exact contract and handler identities."""
    if (
        not isinstance(record, dict)
        or set(record) != _PLAN_KEYS
        or type(record["version"]) is not int
        or record["version"] != 1
        or not all(
            isinstance(record[key], str) and _SHA256.fullmatch(record[key])
            for key in ("sourceProfileSha256", "drainedProfileSha256")
        )
        or not isinstance(record["change"], dict)
        or set(record["change"]) != {"dependencies", "runtime"}
        or type(record["change"]["runtime"]) is not bool
        or not _has_valid_dependencies(record["change"]["dependencies"])
        or not isinstance(record.get("drainedContracts"), list)
        or not isinstance(record.get("drainedHandlers"), list)
        or len(record["drainedContracts"]) > _MAXIMUM_ENTRIES
        or len(record["drainedHandlers"]) > _MAXIMUM_ENTRIES
    ):
        raise ServiceFault("invalid_upgrade_plan", 400)
    for reference in record["drainedContracts"]:
        validate_record("ContractRef", reference)
    for reference in record["drainedHandlers"]:
        validate_record("DefinitionRef", reference)


def require_plan_binding(record: Any, drained_profile: Any) -> None:
    """Bind activation to the exact drained profile and a well-formed plan record.

    Run this before any database read so a mismatched or edited profile is refused
    without observing or changing state.
    """
    validate_plan_record(record)
    if _sha256(drained_profile) != record.get("drainedProfileSha256"):
        raise ServiceFault("upgrade_plan_mismatch", 409)


def plan_activation(
    record: dict[str, Any],
    drained_profile: dict[str, Any],
    catalog: dict[str, Any],
    manifest: dict[str, Any],
    settlement: Settlement,
    replacements: list[dict[str, Any]],
    known_versions: dict[tuple[str, str], str],
) -> ActivationPlan:
    """Re-enable drained bindings, or install exact replacements, only after settlement.

    ``catalog`` and ``manifest`` describe the replacement installation. A drained
    contract without a replacement is re-enabled with its unchanged exact identity
    on the new implementation. A replacement must use a new version: an accepted
    name/version keeps its first digest forever, so reusing one would silently
    substitute a different contract. A replacement names exactly one drained
    entry and inherits its availability and suspension, so activation never
    advertises anything that was not available before the drain.
    """
    require_plan_binding(record, drained_profile)
    if not settlement.settled:
        raise ServiceFault("upgrade_unsettled", 409)
    _contract_profile(drained_profile)
    registrations, _ = _installation(catalog, manifest)
    drained = {_reference_key(reference): reference for reference in record["drainedContracts"]}
    replaced: dict[str, dict[str, Any]] = {}
    for item in replacements:
        validate_record("CapabilityPublication", item)
        reference = item["contractRef"]
        # Exactly one drained version of the name, so no other entry can be
        # silently re-enabled in place of the one the operator meant.
        targets = [key for key in drained if key[0] == reference["name"]]
        if reference["name"] in replaced or len(targets) != 1:
            raise ServiceFault("replacement_not_drained", 400)
        previous = known_versions.get(_reference_key(reference))
        if previous is not None and previous != reference["sha256"]:
            raise ServiceFault("contract_version_reused", 409)
        replaced[reference["name"]] = item
    profile: dict[str, Any] = {"version": 1, "capabilities": []}
    for entry in copy.deepcopy(drained_profile["capabilities"]):
        reference = entry["publication"]["contractRef"]
        if _reference_key(reference) in drained:
            replacement = replaced.pop(reference["name"], None)
            if entry["availability"] == "draining":
                entry["availability"] = "available"
            if replacement is not None:
                entry = {
                    "publication": copy.deepcopy(replacement),
                    "availability": entry["availability"],
                    "suspended": entry["suspended"],
                }
        profile["capabilities"].append(entry)
    # Recheck the complete result with the runtime's own startup rules.
    _contract_profile(profile)
    installed = {
        rfc8785.dumps(item["capabilityRef"])
        for item in registrations
        if item["role"] == "capability"
    }
    published: list[dict[str, str]] = []
    for entry in profile["capabilities"]:
        reference = entry["publication"]["contractRef"]
        if entry["availability"] != "available":
            continue
        if rfc8785.dumps(reference) not in installed:
            raise ServiceFault("replacement_handler_missing", 400)
        if not entry["suspended"]:
            published.append(dict(reference))
    published.sort(key=_reference_key)
    return ActivationPlan(
        profile,
        {"capabilityRefs": published, "availability": "available" if published else "draining"},
    )
