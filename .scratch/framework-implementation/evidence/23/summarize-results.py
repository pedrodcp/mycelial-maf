"""Summarize retained final reports without replacing or rewriting raw test evidence."""

import hashlib
import json
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPORTS = [
    "linux/45-race.xml",
    "linux/23-outcomes.xml",
    "linux/48-work-final.xml",
    "linux/23-expiry.xml",
    "linux/23-faults-final.xml",
    "linux/23-regression.xml",
    "linux/23-regression-tail.xml",
    "linux/23-closed-request.xml",
]


def report(path: str) -> tuple[dict[str, object], dict[str, str]]:
    cases = {}
    for case in ET.parse(ROOT / path).iter("testcase"):
        identity = case.attrib["classname"] + "::" + case.attrib["name"]
        state = (
            "failed"
            if case.find("failure") is not None or case.find("error") is not None
            else "skipped" if case.find("skipped") is not None else "passed"
        )
        assert identity not in cases, identity
        cases[identity] = state
    counts: dict[str, object] = {"report": path, "tests": len(cases)}
    for state in ("passed", "failed", "skipped"):
        counts[state] = sum(value == state for value in cases.values())
    return counts, cases


summaries, distinct = [], {}
for path in REPORTS:
    counts, cases = report(path)
    summaries.append(counts)
    for identity, state in cases.items():
        if identity in distinct:
            assert any(name in identity for name in ("[expired-work_environment0]", "test_plan_dispatch_rechecks_authority_and_requires_requester_validation", "test_suspension_closes_an_unsent_request_and_resume_cannot_revive_it")), identity
        distinct[identity] = state
assert distinct and all(state == "passed" for state in distinct.values())
result = {
    "runtimeSource": "711777bae23b61be3b4f40765fd119781388d428",
    "finalFixtureSource": "711777b",

    "finalReports": summaries,
    "distinctFinalComponentPasses": len(distinct),
    "caseOutcomes": distinct,
    "historicalReports": ["linux/28-work.xml", "linux/39-faults.xml", "linux/41-race.xml", "linux/43-race.xml", "linux/51-expiry.xml", "linux/53-faults-final.xml", "linux/55-faults-final.xml"],
    "aggregation": "Reports retain source phases and raw failures. Latest passing reruns supersede only the same case; the retry correction reruns its failed planning case, all remaining regressions and closed-request denial without repeating unaffected earlier passes.",
    "sourcePhases": {
        "outcomesAndRootWorkRuntime": "b5b0081",
        "expiryFixture": "67dde90",
        "stoppingRaceFixture": "715dc17",
        "retryCorrectionAndRemainingRegressions": "711777b",
    },
}
(ROOT / "test-results.json").write_text(json.dumps(result, indent=2) + "\n")

native = json.loads((ROOT / "native-manifest.json").read_text())
linux = json.loads((ROOT / "linux/23-linux-manifest.log").read_text())
assert native["sourceMatchesInstalled"] and linux["sourceMatchesInstalled"]
assert native["files"] == linux["files"]
wheel = Path("dist/mycelial_maf-0.1.0.dev0-py3-none-any.whl")
wheel_sha = hashlib.sha256(wheel.read_bytes()).hexdigest()
assert wheel_sha == (ROOT / "linux/wheel-sha256.txt").read_text().split()[0]
quality_native, _ = report("native-quality.xml")
quality_linux, _ = report("linux/23-linux-quality.xml")
assert quality_native["failed"] == quality_linux["failed"] == 0
commands = json.loads((ROOT / "linux/23-correction-exit-codes.json").read_text())
original_commands = json.loads((ROOT / "linux/48-component-exit-codes.json").read_text())
quality_commands = json.loads((ROOT / "linux/23-final-exit-codes.json").read_text())
assert [command["name"] for command in commands] == ["regression-tail", "closed-request", "quality-build-manifest"]
assert [command["name"] for command in quality_commands] == ["quality", "build", "manifest"]
assert all(command["exitCode"] == 0 for command in commands + quality_commands)
qualification = {
    "ticket": "23",
    "date": "2026-11-11",
    "base": "9c681801afd903fd8701967e78be96a6176617f3",
    "runtimeSource": result["runtimeSource"],
    "finalFixtureSource": result["finalFixtureSource"],
    "results": {"nativeQuality": quality_native, "linuxQuality": quality_linux, "components": summaries},
    "distinctRealLinuxComponentPasses": len(distinct),
    "review": {"standardsResidualFindings": 0, "specResidualFindings": 0},
    "wheelSha256": wheel_sha,
    "matchingInstalledSourceResourceEntries": len(native["files"]),
    "linuxCommands": commands,
    "originalFinalCohortCommands": original_commands,
    "linuxQualityCommands": quality_commands,
    "configuration": {
        "vm": "Existing Ubuntu ARM64 Lima; 4 CPUs / 6 GiB / 32 GiB",
        "image": "mycelial-outcomes-compat:local",
        "trustedEvidence": "Installed SQL-only synthetic evidence/check adapters; no peer-supplied outcomes",
        "rootWork": "Actual independently owned provider, TLS/DPoP, trusted development process workers",
        "compositeAssessmentSeconds": 10,
        "rootWorkAcceptanceSeconds": 90,
        "expiryGoalDeadlineSeconds": 90,
        "expiryWorkerSleepSeconds": 180,
        "ordinaryRootWorkerSleepSeconds": 20,
        "delayedSnapshotHoldBoundSeconds": 120,
        "goalCheckExecutionSeconds": 1,
        "humanCli": "Real MFA with private DBus/Secret Service credential session",
    },
    "remainingGates": [
        "Default production domain evidence/observation integrations",
        "Standing renewal (24), remote artifact transfer (26), production requester validator selection (27)",
        "Default composite-window and reference-hardware performance qualification",
        "Supported topology, Linux security isolation, reference workload, soak and release qualification",
    ],
    "githubActionsDispatched": False,
    "dependencyChanges": False,
    "newNetworkAdvisoryAudit": False,
    "stopBoundary": "Create feature PR into develop; do not merge or claim ticket 24",
}
(ROOT / "qualification.json").write_text(json.dumps(qualification, indent=2) + "\n")
print(json.dumps({"componentPasses": len(distinct), "nativeQuality": quality_native, "linuxQuality": quality_linux, "wheelSha256": wheel_sha, "matchingEntries": len(native["files"])}, indent=2))
