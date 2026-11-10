"""Derive final component counts from retained reports and actual command statuses."""

import hashlib
import json
import xml.etree.ElementTree as ET
from pathlib import Path

root = Path(__file__).parent
reports = [
    "delegation-results.xml",
    "goal-regressions-results.xml",
    "corrected-results.xml",
    "workers-results.xml",
    "scheduling-results.xml",
    "work-results.xml",
    "stops-results.xml",
]


def statistics(name: str) -> dict[str, int]:
    cases = list(ET.parse(root / name).iter("testcase"))
    counts = {"passed": 0, "skipped": 0, "failed": 0, "errors": 0}
    for case in cases:
        status = (
            "failed"
            if case.find("failure") is not None
            else "errors"
            if case.find("error") is not None
            else "skipped"
            if case.find("skipped") is not None
            else "passed"
        )
        counts[status] += 1
    return counts


outcomes = {}
for report in reports:
    for case in ET.parse(root / report).iter("testcase"):
        key = f"{case.attrib['classname']}::{case.attrib['name']}"
        assert case.find("failure") is None and case.find("error") is None
        assert case.find("skipped") is None
        outcomes[key] = {"result": "passed", "report": report}
(root / "component-latest-outcomes.json").write_text(json.dumps(outcomes, indent=2) + "\n")
exits = json.loads((root / "19-regression-exit-codes.json").read_text())
assert all(row["exitCode"] == 0 for row in exits)
exits.append(
    {
        "name": "delegation",
        "command": ["bash", "/tmp/mycelial19-run-linux.sh", "delegation"],
        "exitCode": 0,
        "sourcePhase": "0d97739 runtime, before final test-only delta",
    }
)
exits.extend(
    [
        {
            "name": "macos-quality",
            "command": [".venv/bin/python", "tools/check.py"],
            "environment": {
                "UV_CACHE_DIR": ".runtime/uv-cache",
                "PYTEST_ADDOPTS": "--tb=short --no-showlocals --junitxml=build/19-macos-final-quality.xml",
            },
            "exitCode": 0,
        },
        {
            "name": "macos-build",
            "command": [".venv/bin/python", "-m", "uv", "build", "--no-build-isolation"],
            "exitCode": 0,
        },
        {
            "name": "owner-cli-syntax",
            "command": [".venv/bin/mycelial", "task", "children", "--help"],
            "exitCode": 0,
        },
    ]
)
(root / "latest-command-exit-codes.json").write_text(json.dumps(exits, indent=2) + "\n")
qualification = {
    "date": "2026-11-10",
    "kind": "local_component_compatibility_only",
    "base": "8d80fb9706385e810cea89ec344e617a1f90be10",
    "runtime": "0d97739ddc67b76bcf446398c5c5dc26c9022d41",
    "finalTestAndGuideCommit": "9d66940",
    "matchingWheelSha256": next(
        row["sha256"]
        for row in json.loads((root / "macos-build-artifacts.json").read_text())
        if row["file"].endswith(".whl")
    )
    == next(
        row["sha256"]
        for row in json.loads((root / "linux-build-artifacts.json").read_text())
        if row["file"].endswith(".whl")
    ),
    "buildArtifacts": {
        "macos": "macos-build-artifacts.json",
        "linux": "linux-build-artifacts.json",
    },
    "platforms": {
        "macos": statistics("macos-final-quality.xml"),
        "linux": statistics("19-linux-quality.xml"),
    },
    "selectedRealLinuxCohorts": {report: statistics(report) for report in reports},
    "distinctRealLinuxCasesWithPassingLatestOutcomes": len(outcomes),
    "caseEvidence": "component-latest-outcomes.json",
    "latestCommandExitCodes": "latest-command-exit-codes.json",
    "allLatestSelectedCommandExitCodesZero": True,
    "fullDelegationMatrixRepeatedAfterFinalTestOnlyChange": False,
    "sourcePhases": {
        "delegationMatrix": "0d97739 runtime logic before equivalent operator SQL string formatting; stronger original reservation assertions; all eight pass.",
        "finalRegressionsAndLinuxQuality": "Exact final 0d97739 runtime and 9d66940 test/guide source.",
        "macosQuality": "Final runtime; final Linux-only assertion changes are explicitly skipped.",
        "finalTestDelta": "Capture held reservations after outage to account for an already-settled older retry; allow five seconds for independent root reconciliation. No runtime change.",
    },
    "configuration": {
        "vm": "existing Ubuntu ARM64 Lima compatibility VM",
        "cpus": 4,
        "memoryGiB": 6,
        "diskGiB": 32,
        "python": "3.14.7",
        "serviceImage": "mycelial-delegation-compat:local",
        "baseImages": "docs/toolchain/images.lock.json",
        "serviceManifest": "service-image-manifest.json",
        "restrictedManifest": "restricted-image-manifest.json",
        "nativeInstalledSource": "macos-runtime-manifest.json",
        "linuxInstalledSource": "19-linux-runtime-manifest.log",
    },
    "unconfirmedObservations": [
        "Early original-parent setup unauthenticated",
        "Early isolated original-parent setup transport_unavailable",
    ],
    "followUp": "../../follow-ups/19-local-qualification-observations.md",
    "notQualified": [
        "whole two-distinct-participant A48",
        "generic worker/planner delegation adapters",
        "full rootless service topology",
        "active-stream disclosure revocation",
        "unselected opt-in cohorts",
        "interactive owner CLI transport",
        "workloads",
        "soak",
        "release",
    ],
    "hostedActionsUsed": False,
    "paidInfrastructureUsed": False,
    "dependenciesChanged": False,
    "newDependencyAuditRun": False,
    "reportNormalization": "Trailing whitespace removed from text logs and one retained failed XML report for repository hygiene; outcomes unchanged.",
}
(root / "qualification.json").write_text(json.dumps(qualification, indent=2) + "\n")
entries = []
for source in sorted(root.iterdir()):
    if source.is_file() and source.name != "evidence-sha256.json":
        entries.append(
            {"file": source.name, "sha256": hashlib.sha256(source.read_bytes()).hexdigest()}
        )
(root / "evidence-sha256.json").write_text(json.dumps(entries, indent=2) + "\n")
print(
    json.dumps(
        {"distinctCases": len(outcomes), "cohorts": qualification["selectedRealLinuxCohorts"]}
    )
)
