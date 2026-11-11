"""Bind native/Linux artifact component reports to the reviewed installed source."""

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
linux = json.loads((root / "26-linux-manifest.json").read_text())
assert native["sourceMatchesInstalled"] and linux["sourceMatchesInstalled"]
assert native["files"] == linux["files"]
native_wheel = (root / "native-wheel.sha256").read_text().split()[0]
linux_wheel = (root / "26-linux-wheel.sha256").read_text().split()[0]
assert native_wheel == linux_wheel
components = suite("26-components.xml")
assert components["skipped"] == 0 and components["passed"] == 42
report = {
    "ticket": 26,
    "date": "2026-11-11",
    "sourceCommit": "e1f6b7d",
    "reviewBase": "d0026a49ffa63a1f28280b068da6c24f2a9e1c05",
    "scope": "Installed private-volume and exact-action disclosure component compatibility; not release qualification",
    "configuration": {"python": "3.14.7", "uv": "0.13.7", "vm": "Ubuntu 24.04.5 LTS ARM64",
        "cpus": 4, "memoryGiB": 6, "diskGiB": 32, "postgres": "17.11", "keycloak": "26.8.1",
        "serviceImage": "mycelial-artifacts-compat:local", "imageLock": "docs/toolchain/images.lock.json",
        "objectBytes": 67108864, "agentBytes": 1073741824, "concurrentTransfers": 2,
        "chunkBytes": 65536, "idleSeconds": 30, "totalSeconds": 120,
        "tighterRegressionBounds": {"chunkBytes": 2, "idleSeconds": 1, "totalSeconds": 2}},
    "nativeQuality": suite("native-quality.xml"),
    "linuxQuality": suite("26-linux-quality.xml"),
    "linuxComponents": {**components, "sourceCommit": "e79bf5a"},
    "finalSourceCorruptionRegression": {**suite("26-corruption.xml"), "sourceCommit": "e1f6b7d"},
    "componentCases": [case.get("classname", "") + "::" + case.get("name", "")
        for case in ElementTree.parse(root / "26-components.xml").iter("testcase")],
    "installedSourceAndResourceEntries": len(native["files"]),
    "nativeLinuxInstalledEntriesMatch": True,
    "wheelSha256": native_wheel,
    "nativeLinuxWheelsMatch": True,
    "independentReview": {"standardsFindings": 0, "specFindings": 0, "reviewedCommit": "e1f6b7d"},
    "hostedActionsDispatched": False,
    "remainingGates": ["production artifact HTTP/native-login transport", "receiver input acknowledgement",
        "provenance-aware derived-file adapters", "physical encryption/device durability",
        "scheduled retention cleanup/backups", "requester validation", "supported topologies",
        "Linux isolation", "reference applications", "50-agent workloads", "soak", "release qualification"],
}
(root / "qualification.json").write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps({key: report[key] for key in ("nativeQuality", "linuxQuality", "linuxComponents", "installedSourceAndResourceEntries", "nativeLinuxWheelsMatch")}, indent=2))
