"""Summarise retained native/Linux component evidence without promoting release gates."""

import json
from pathlib import Path
from xml.etree import ElementTree

root = Path(__file__).resolve().parent


def suite(name: str) -> dict[str, int]:
    suites = ElementTree.parse(root / name).getroot().findall("testsuite")
    result = {key: sum(int(item.get(key, "0")) for item in suites)
              for key in ("tests", "failures", "errors", "skipped")}
    result["passed"] = result["tests"] - result["failures"] - result["errors"] - result["skipped"]
    assert result["failures"] == result["errors"] == 0
    return result


native = json.loads((root / "native-manifest.json").read_text())
linux = json.loads((root / "25-linux-manifest.json").read_text())
assert native["sourceMatchesInstalled"] and linux["sourceMatchesInstalled"]
assert native["files"] == linux["files"]
native_wheel = (root / "native-wheel.sha256").read_text().split()[0]
linux_wheel = (root / "25-linux-wheel.sha256").read_text().split()[0]
assert native_wheel == linux_wheel
components = suite("25-components.xml")
report = {
    "ticket": 25,
    "date": "2026-11-11",
    "sourceCommit": "8f16e29",
    "reviewBase": "e3f04c1b16c09740cd8086c5d62f34a8f454ec81",
    "scope": "Local PostgreSQL/Keycloak and trusted-process component compatibility; not release qualification",
    "configuration": {"python": "3.14.7", "uv": "0.13.7", "vm": "Ubuntu 24.04.5 LTS ARM64",
        "cpus": 4, "memoryGiB": 6, "diskGiB": 32, "postgres": "17.11", "keycloak": "26.8.1",
        "serviceImage": "mycelial-knowledge-compat:local", "imageLock": "docs/toolchain/images.lock.json",
        "explicitCompositePlannerSeconds": 10, "productionPlannerSeconds": 2},
    "nativeQuality": suite("native-quality.xml"),
    "linuxQuality": suite("25-linux-quality.xml"),
    "linuxComponents": components,
    "componentCases": [case.get("classname", "") + "::" + case.get("name", "")
        for case in ElementTree.parse(root / "25-components.xml").iter("testcase")],
    "installedSourceAndResourceEntries": len(native["files"]),
    "nativeLinuxInstalledEntriesMatch": True,
    "wheelSha256": native_wheel,
    "nativeLinuxWheelsMatch": True,
    "independentReview": {"standardsFindings": 0, "specFindings": 0},
    "hostedActionsDispatched": False,
    "remainingGates": ["production domain adapters", "artifact streaming", "requester validation", "physical cleanup/backups",
        "supported topologies", "Linux isolation", "reference applications", "50-agent workloads", "soak", "release qualification"],
}
(root / "qualification.json").write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps({key: report[key] for key in ("nativeQuality", "linuxQuality", "linuxComponents", "installedSourceAndResourceEntries", "nativeLinuxWheelsMatch")}, indent=2))
