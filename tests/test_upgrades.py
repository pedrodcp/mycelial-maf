"""Verify controlled capability upgrades drain the exact dependency blast radius."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pytest

from mycelial.policy import definition_reference

pytestmark = pytest.mark.acceptance("A05", "A39", "A40", "A82")

AGENT = "00000000-0000-4000-8000-000000000501"


def publication(name: str) -> dict[str, Any]:
    """Build a canonical provider publication from the synthetic reference body."""
    from mycelial.capabilities import CapabilityDefinition

    body = copy.deepcopy(
        json.loads(Path("docs/contracts/v1/reference-applications.json").read_text())[
            "capabilities"
        ][0]["body"]
    )
    body.update(providerAgentId=AGENT, name=name, version="1")
    return dict(CapabilityDefinition.from_body(json.dumps(body).encode()).publication())


def registration(name: str, role: str, image: str, contract: dict[str, Any] | None) -> Any:
    """Return an installed handler registration with its non-circular self reference."""
    body: dict[str, Any] = {
        "handlerRef": {"name": name, "version": "1", "sha256": "0" * 64},
        "role": role,
        "imageDigest": "sha256:" + image * 64,
        "launchProfileRef": {"name": "trusted-python", "version": "1", "sha256": "a" * 64},
        "entrypointAlias": name,
        "inputSchema": {},
        "outputSchema": {},
    }
    if contract is not None:
        body["capabilityRef"] = contract["contractRef"]
    body["handlerRef"] = definition_reference(body)
    return body


class Installation:
    """Hold one agent's installed contract profile, handler catalog and dependency manifest."""

    def __init__(self) -> None:
        self.profiles = {name: publication(name) for name in ("alpha", "beta", "gamma")}
        self.handlers = {
            "alpha": registration("alpha", "capability", "1", self.profiles["alpha"]),
            "beta": registration("beta", "capability", "1", self.profiles["beta"]),
            "gamma": registration("gamma", "capability", "2", self.profiles["gamma"]),
            "validator": registration("validator", "result_validator", "2", None),
        }
        self.contracts: dict[str, Any] = {
            "version": 1,
            "capabilities": [
                {
                    "publication": self.profiles[name],
                    "availability": "available",
                    "suspended": False,
                }
                for name in ("alpha", "beta", "gamma")
            ],
        }
        self.catalog: dict[str, Any] = {
            "version": 1,
            "handlers": [
                {"registration": handler, "script": f"/opt/handlers/{name}.py", "adapters": []}
                for name, handler in self.handlers.items()
            ],
        }
        self.manifest: dict[str, Any] = {
            "version": 1,
            "handlers": [
                {
                    "handlerRef": self.handlers["alpha"]["handlerRef"],
                    "dependencies": ["library:csv-1"],
                },
                {"handlerRef": self.handlers["beta"]["handlerRef"], "dependencies": []},
                {
                    "handlerRef": self.handlers["gamma"]["handlerRef"],
                    "dependencies": ["library:csv-1", "library:stats-3"],
                },
                {
                    "handlerRef": self.handlers["validator"]["handlerRef"],
                    "dependencies": ["library:stats-3"],
                },
            ],
        }

    def ref(self, name: str) -> dict[str, str]:
        return dict(self.profiles[name]["contractRef"])


def availability(profile: dict[str, Any]) -> dict[str, tuple[str, bool]]:
    return {
        entry["publication"]["contractRef"]["name"]: (entry["availability"], entry["suspended"])
        for entry in profile["capabilities"]
    }


def test_shared_library_change_drains_every_dependent_binding_and_only_those() -> None:
    from mycelial.services.upgrades import UpgradeChange, plan_drain

    installed = Installation()
    plan = plan_drain(
        installed.contracts,
        installed.catalog,
        installed.manifest,
        UpgradeChange(frozenset({"library:csv-1"})),
    )

    assert availability(plan.profile) == {
        "alpha": ("draining", False),
        "beta": ("available", False),
        "gamma": ("draining", False),
    }
    assert plan.publication == {
        "capabilityRefs": [installed.ref("beta")],
        "availability": "available",
    }
    assert plan.record["drainedContracts"] == [installed.ref("alpha"), installed.ref("gamma")]
    assert plan.record["drainedHandlers"] == [
        installed.handlers["alpha"]["handlerRef"],
        installed.handlers["gamma"]["handlerRef"],
    ]
    # The installed input stays unchanged; the operator writes the returned copy.
    assert availability(installed.contracts)["alpha"] == ("available", False)


@pytest.mark.parametrize("defect", ["missing_handler", "extra_handler", "unknown_change"])
def test_incomplete_manifest_or_unknown_dependency_fails_closed(defect: str) -> None:
    from mycelial.services.settings import ServiceFault
    from mycelial.services.upgrades import UpgradeChange, plan_drain

    installed = Installation()
    change = UpgradeChange(frozenset({"library:csv-1"}))
    if defect == "missing_handler":
        installed.manifest["handlers"].pop()
    elif defect == "extra_handler":
        installed.manifest["handlers"].append(
            {"handlerRef": {"name": "gone", "version": "1", "sha256": "f" * 64}, "dependencies": []}
        )
    else:
        change = UpgradeChange(frozenset({"library:unlisted-9"}))

    with pytest.raises(ServiceFault) as raised:
        plan_drain(installed.contracts, installed.catalog, installed.manifest, change)
    assert raised.value.code == (
        "unknown_upgrade_dependency"
        if defect == "unknown_change"
        else "dependency_manifest_incomplete"
    )


@pytest.mark.parametrize(
    "mutate",
    [
        lambda m: m.update(version=2),
        lambda m: m["handlers"][0].update(dependencies=["not typed"]),
        lambda m: m["handlers"][0].update(dependencies=["library:a"] * 2),
        lambda m: m["handlers"][0].update(extra=True),
        lambda m: m["handlers"].append(copy.deepcopy(m["handlers"][0])),
    ],
)
def test_malformed_manifest_is_rejected(mutate: Any) -> None:
    from mycelial.services.settings import ServiceFault
    from mycelial.services.upgrades import UpgradeChange, plan_drain

    installed = Installation()
    mutate(installed.manifest)
    with pytest.raises(ServiceFault) as raised:
        plan_drain(
            installed.contracts,
            installed.catalog,
            installed.manifest,
            UpgradeChange(frozenset({"library:csv-1"})),
        )
    assert raised.value.code == "invalid_dependency_manifest"


def test_shared_image_change_reaches_decision_handlers_and_their_capabilities() -> None:
    from mycelial.services.upgrades import UpgradeChange, plan_drain

    installed = Installation()
    image = "image:" + installed.handlers["validator"]["imageDigest"]
    plan = plan_drain(
        installed.contracts,
        installed.catalog,
        installed.manifest,
        UpgradeChange(frozenset({image})),
    )
    # gamma and the validator share one image; alpha/beta use another.
    assert availability(plan.profile)["gamma"] == ("draining", False)
    assert plan.record["drainedContracts"] == [installed.ref("gamma")]
    assert plan.record["drainedHandlers"] == [
        installed.handlers["gamma"]["handlerRef"],
        installed.handlers["validator"]["handlerRef"],
    ]


def test_runtime_wide_change_drains_whole_agent() -> None:
    from mycelial.services.upgrades import UpgradeChange, plan_drain

    installed = Installation()
    plan = plan_drain(
        installed.contracts,
        installed.catalog,
        installed.manifest,
        UpgradeChange(frozenset(), runtime=True),
    )
    assert {state for state, _ in availability(plan.profile).values()} == {"draining"}
    assert plan.publication == {"capabilityRefs": [], "availability": "draining"}
    assert len(plan.record["drainedHandlers"]) == 4


def test_security_suspension_takes_precedence_over_upgrade_planning() -> None:
    from mycelial.services.upgrades import UpgradeChange, plan_drain

    installed = Installation()
    installed.contracts["capabilities"][0]["suspended"] = True  # alpha, affected
    installed.contracts["capabilities"][1]["suspended"] = True  # beta, unaffected
    plan = plan_drain(
        installed.contracts,
        installed.catalog,
        installed.manifest,
        UpgradeChange(frozenset({"library:csv-1"})),
    )
    assert availability(plan.profile) == {
        "alpha": ("draining", True),
        "beta": ("available", True),
        "gamma": ("draining", False),
    }
    # Nothing suspended is advertised, even though beta is outside the blast radius.
    assert plan.publication == {"capabilityRefs": [], "availability": "draining"}


def test_drained_profile_declines_new_exact_requests_but_keeps_accepted_pins() -> None:
    from mycelial.services.settings import ServiceFault
    from mycelial.services.upgrades import UpgradeChange, plan_drain
    from mycelial.services.work_contracts import WorkContracts

    installed = Installation()
    installed.contracts["capabilities"][2]["suspended"] = True  # gamma, revoked while draining
    plan = plan_drain(
        installed.contracts,
        installed.catalog,
        installed.manifest,
        UpgradeChange(frozenset({"library:csv-1"})),
    )
    contracts = WorkContracts.from_body(AGENT, plan.profile)

    with pytest.raises(ServiceFault) as declined:
        contracts.select(installed.ref("alpha"), new=True)
    assert (declined.value.code, declined.value.status) == ("contract_unavailable", 409)
    # Accepted work keeps executing under the exact original contract.
    retained = contracts.select(installed.ref("alpha"), new=False)
    assert retained.definition.publication() == installed.profiles["alpha"]
    assert contracts.select(installed.ref("beta"), new=True).availability == "available"
    # Security suspension is not postponed until the drain finishes.
    with pytest.raises(ServiceFault) as suspended:
        contracts.select(installed.ref("gamma"), new=False)
    assert (suspended.value.code, suspended.value.status) == ("security_suspension", 403)
    # No silent substitution: another digest under the same name is never selected.
    with pytest.raises(ServiceFault) as substituted:
        contracts.select({**installed.ref("alpha"), "sha256": "e" * 64}, new=False)
    assert substituted.value.code == "contract_unavailable"


def drained(installed: Installation) -> Any:
    from mycelial.services.upgrades import UpgradeChange, plan_drain

    return plan_drain(
        installed.contracts,
        installed.catalog,
        installed.manifest,
        UpgradeChange(frozenset({"library:csv-1"})),
    )


def test_activation_waits_until_original_work_settles() -> None:
    from mycelial.services.settings import ServiceFault
    from mycelial.services.upgrades import Settlement, plan_activation

    installed = Installation()
    plan = drained(installed)
    pending = Settlement({"pendingRequests": 0, "openTasks": 1, "activeWorkerSessions": 1})
    assert not pending.settled
    with pytest.raises(ServiceFault) as raised:
        plan_activation(
            plan.record, plan.profile, installed.catalog, installed.manifest, pending, [], {}
        )
    assert (raised.value.code, raised.value.status) == ("upgrade_unsettled", 409)

    settled = Settlement({"pendingRequests": 0, "openTasks": 0, "activeWorkerSessions": 0})
    activation = plan_activation(
        plan.record, plan.profile, installed.catalog, installed.manifest, settled, [], {}
    )
    assert availability(activation.profile) == {
        "alpha": ("available", False),
        "beta": ("available", False),
        "gamma": ("available", False),
    }
    assert activation.publication == {
        "capabilityRefs": [installed.ref(name) for name in ("alpha", "beta", "gamma")],
        "availability": "available",
    }


def test_activation_installs_new_version_but_never_reuses_an_accepted_version() -> None:
    from mycelial.services.settings import ServiceFault
    from mycelial.services.upgrades import Settlement, plan_activation

    installed = Installation()
    plan = drained(installed)
    settled = Settlement({"openTasks": 0})
    replacement = publication("alpha")
    replacement["body"]["version"] = replacement["contractRef"]["version"] = "2"
    replacement["body"]["description"] = "Replacement implementation contract."
    from mycelial.capabilities import CapabilityDefinition

    replacement = dict(
        CapabilityDefinition.from_body(json.dumps(replacement["body"]).encode()).publication()
    )
    handler = registration("alpha-2", "capability", "3", replacement)
    catalog = copy.deepcopy(installed.catalog)
    catalog["handlers"][0] = {"registration": handler, "script": "/opt/a2.py", "adapters": []}
    manifest = copy.deepcopy(installed.manifest)
    manifest["handlers"][0] = {
        "handlerRef": handler["handlerRef"],
        "dependencies": ["library:csv-2"],
    }
    accepted = {("alpha", "1"): installed.ref("alpha")["sha256"]}

    activation = plan_activation(
        plan.record, plan.profile, catalog, manifest, settled, [replacement], accepted
    )
    names = [
        (
            entry["publication"]["contractRef"]["name"],
            entry["publication"]["contractRef"]["version"],
        )
        for entry in activation.profile["capabilities"]
    ]
    assert names == [("alpha", "2"), ("beta", "1"), ("gamma", "1")]

    # A different digest published under an already accepted name/version is a
    # silent substitution and is refused.
    reused = copy.deepcopy(replacement)
    reused["body"]["version"] = reused["contractRef"]["version"] = "1"
    reused = dict(CapabilityDefinition.from_body(json.dumps(reused["body"]).encode()).publication())
    handler = registration("alpha-2", "capability", "3", reused)
    catalog["handlers"][0]["registration"] = handler
    manifest["handlers"][0]["handlerRef"] = handler["handlerRef"]
    with pytest.raises(ServiceFault) as raised:
        plan_activation(plan.record, plan.profile, catalog, manifest, settled, [reused], accepted)
    assert raised.value.code == "contract_version_reused"


@pytest.mark.parametrize("defect", ["plan_mismatch", "handler_missing", "not_drained"])
def test_activation_rejects_inconsistent_inputs(defect: str) -> None:
    from mycelial.services.settings import ServiceFault
    from mycelial.services.upgrades import Settlement, plan_activation

    installed = Installation()
    plan = drained(installed)
    profile, catalog, manifest = plan.profile, installed.catalog, installed.manifest
    replacements: list[dict[str, Any]] = []
    if defect == "plan_mismatch":
        profile = copy.deepcopy(profile)
        profile["capabilities"][0]["availability"] = "available"
    elif defect == "handler_missing":
        catalog = copy.deepcopy(catalog)
        manifest = copy.deepcopy(manifest)
        del catalog["handlers"][0], manifest["handlers"][0]
    else:
        replacements = [publication("beta")]
    with pytest.raises(ServiceFault) as raised:
        plan_activation(plan.record, profile, catalog, manifest, Settlement({}), replacements, {})
    assert (
        raised.value.code
        == {
            "plan_mismatch": "upgrade_plan_mismatch",
            "handler_missing": "replacement_handler_missing",
            "not_drained": "replacement_not_drained",
        }[defect]
    )


def test_activation_keeps_security_suspension() -> None:
    from mycelial.services.upgrades import Settlement, plan_activation

    installed = Installation()
    installed.contracts["capabilities"][0]["suspended"] = True
    plan = drained(installed)
    activation = plan_activation(
        plan.record, plan.profile, installed.catalog, installed.manifest, Settlement({}), [], {}
    )
    assert availability(activation.profile)["alpha"] == ("available", True)
    assert installed.ref("alpha") not in activation.publication["capabilityRefs"]


def run_cli(*arguments: str) -> Any:
    import subprocess
    import sys

    return subprocess.run(
        [sys.executable, "-m", "mycelial", "upgrade", *arguments],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )


def write(path: Path, value: Any, mode: int = 0o600) -> Path:
    path.write_text(json.dumps(value))
    path.chmod(mode)
    return path


def test_upgrade_plan_cli_writes_protected_drain_files_once(tmp_path: Path) -> None:
    installed = Installation()
    contracts = write(tmp_path / "contracts.json", installed.contracts)
    catalog = write(tmp_path / "catalog.json", installed.catalog)
    manifest = write(tmp_path / "manifest.json", installed.manifest)
    output = tmp_path / "drain"
    arguments = [
        "plan",
        "--contracts",
        str(contracts),
        "--catalog",
        str(catalog),
        "--manifest",
        str(manifest),
        "--change",
        "library:csv-1",
        "--output",
        str(output),
    ]
    result = run_cli(*arguments)
    assert result.returncode == 0, result.stderr
    assert (output.stat().st_mode & 0o777) == 0o700
    for name in ("work-contracts.json", "upgrade-plan.json", "directory-capabilities.json"):
        assert ((output / name).stat().st_mode & 0o777) == 0o600
    profile = json.loads((output / "work-contracts.json").read_text())
    assert availability(profile)["alpha"] == ("draining", False)
    assert json.loads((output / "directory-capabilities.json").read_text()) == {
        "capabilityRefs": [installed.ref("beta")],
        "availability": "available",
    }
    assert json.loads(result.stdout)["drainedContracts"] == [
        installed.ref("alpha"),
        installed.ref("gamma"),
    ]

    # Never overwrite an earlier plan, and never read group/world-writable inputs.
    again = run_cli(*arguments)
    assert again.returncode == 2 and "upgrade_output_exists" in again.stderr
    contracts.chmod(0o666)
    unsafe = run_cli(*arguments[:-1], str(tmp_path / "other"))
    assert unsafe.returncode == 2 and "unsafe_configuration_file" in unsafe.stderr
    assert not (tmp_path / "other").exists()


def test_upgrade_cli_requires_explicit_change_and_rejects_unknown_dependency(
    tmp_path: Path,
) -> None:
    installed = Installation()
    common = [
        "--contracts",
        str(write(tmp_path / "contracts.json", installed.contracts)),
        "--catalog",
        str(write(tmp_path / "catalog.json", installed.catalog)),
        "--manifest",
        str(write(tmp_path / "manifest.json", installed.manifest)),
        "--output",
        str(tmp_path / "drain"),
    ]
    missing = run_cli("plan", *common)
    assert missing.returncode == 2 and "upgrade_change_required" in missing.stderr
    unknown = run_cli("plan", *common, "--change", "library:absent-1")
    assert unknown.returncode == 2 and "unknown_upgrade_dependency" in unknown.stderr
    assert not (tmp_path / "drain").exists()


def test_upgrade_activate_cli_refuses_a_profile_that_differs_from_the_plan(
    tmp_path: Path,
) -> None:
    installed = Installation()
    plan = drained(installed)
    changed = copy.deepcopy(plan.profile)
    changed["capabilities"][0]["availability"] = "available"
    database = tmp_path / "database.toml"
    database.write_text(
        'host="localhost"\nname="absent"\nrole="runtime_absent"\n'
        f'password_file="{tmp_path / "absent.password"}"\nca_file="{tmp_path / "ca.crt"}"\n'
    )
    result = run_cli(
        "activate",
        "--plan",
        str(write(tmp_path / "plan.json", plan.record)),
        "--contracts",
        str(write(tmp_path / "contracts.json", changed)),
        "--catalog",
        str(write(tmp_path / "catalog.json", installed.catalog)),
        "--manifest",
        str(write(tmp_path / "manifest.json", installed.manifest)),
        "--database",
        str(database),
        "--output",
        str(tmp_path / "activation"),
    )
    # The plan binding is checked before any database connection is attempted.
    assert result.returncode == 5 and "upgrade_plan_mismatch" in result.stderr
    assert not (tmp_path / "activation").exists()


def test_replacement_inherits_drained_availability_and_must_be_unambiguous() -> None:
    from mycelial.capabilities import CapabilityDefinition
    from mycelial.services.settings import ServiceFault
    from mycelial.services.upgrades import Settlement, plan_activation

    def version(name: str, number: str) -> dict[str, Any]:
        body = copy.deepcopy(publication(name)["body"])
        body["version"] = number
        return dict(CapabilityDefinition.from_body(json.dumps(body).encode()).publication())

    installed = Installation()
    installed.contracts["capabilities"][0]["availability"] = "unavailable"  # alpha
    plan = drained(installed)
    replacement = version("alpha", "2")
    handler = registration("alpha-2", "capability", "1", replacement)
    catalog = copy.deepcopy(installed.catalog)
    catalog["handlers"][0] = {"registration": handler, "script": "/opt/a2.py", "adapters": []}
    manifest = copy.deepcopy(installed.manifest)
    manifest["handlers"][0] = {"handlerRef": handler["handlerRef"], "dependencies": []}
    activation = plan_activation(
        plan.record, plan.profile, catalog, manifest, Settlement({}), [replacement], {}
    )
    # An entry withdrawn before the drain is not advertised by its replacement.
    assert availability(activation.profile)["alpha"] == ("unavailable", False)
    assert installed.ref("beta") in activation.publication["capabilityRefs"]
    assert all(ref["name"] != "alpha" for ref in activation.publication["capabilityRefs"])

    # Two drained versions of one name: a replacement cannot pick one silently.
    installed = Installation()
    second = version("alpha", "9")
    second_handler = registration("alpha-9", "capability", "1", second)
    installed.contracts["capabilities"].append(
        {"publication": second, "availability": "available", "suspended": False}
    )
    installed.catalog["handlers"].append(
        {"registration": second_handler, "script": "/opt/a9.py", "adapters": []}
    )
    installed.manifest["handlers"].append(
        {"handlerRef": second_handler["handlerRef"], "dependencies": ["library:csv-1"]}
    )
    plan = drained(installed)
    with pytest.raises(ServiceFault) as raised:
        plan_activation(
            plan.record,
            plan.profile,
            installed.catalog,
            installed.manifest,
            Settlement({}),
            [version("alpha", "10")],
            {},
        )
    assert raised.value.code == "replacement_not_drained"


@pytest.mark.parametrize(
    "mutate",
    [
        lambda r: r.update(extra=True),
        lambda r: r.pop("change"),
        lambda r: r.update(drainedProfileSha256="not-a-digest"),
        lambda r: r["change"].update(runtime="yes"),
        lambda r: r["drainedContracts"].append({"name": "x"}),
    ],
)
def test_tampered_plan_record_is_rejected_before_any_database_read(mutate: Any) -> None:
    from mycelial.services.settings import ServiceFault
    from mycelial.services.upgrades import require_plan_binding

    installed = Installation()
    plan = drained(installed)
    record = copy.deepcopy(plan.record)
    mutate(record)
    with pytest.raises(ServiceFault) as raised:
        require_plan_binding(record, plan.profile)
    assert raised.value.code in {"invalid_upgrade_plan", "invalid_request"}


def test_upgrade_status_reports_unavailable_storage_never_settled(tmp_path: Path) -> None:
    from tools.identity_fixture import available_port

    installed = Installation()
    password = tmp_path / "runtime.password"
    password.write_text("unused")
    password.chmod(0o600)
    database = tmp_path / "database.toml"
    database.write_text(
        f'host="127.0.0.1"\nport={available_port()}\nname="absent"\nrole="runtime_absent"\n'
        f'password_file="{password}"\nca_file="{tmp_path / "ca.crt"}"\n'
    )
    result = run_cli(
        "status",
        "--plan",
        str(write(tmp_path / "plan.json", drained(installed).record)),
        "--database",
        str(database),
    )
    assert result.returncode == 7, result.stderr
    assert "storage_unavailable" in result.stderr
    assert "settled" not in result.stdout
