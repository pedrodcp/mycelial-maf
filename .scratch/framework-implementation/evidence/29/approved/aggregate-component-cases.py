"""Select successful cases from versioned cohorts without rewriting failed summaries."""

from __future__ import annotations

import json
from pathlib import Path
from xml.etree import ElementTree

ROOT = Path(__file__).resolve().parent
COHORTS = (
    ("core-disk-pressure.xml", "be5113d", "be5113d"),
    ("29-approved-final-remaining.xml", "be5113d", "be5113d"),
    ("performance-cleanup-name-collision.xml", "be5113d", "a950114"),
    ("29-approved-final-sql.xml", "1828343", "de5a14a"),
    ("29-approved-final-roles.xml", "1828343", "de5a14a"),
)


def main() -> None:
    """Prefer the latest successful execution when a case was strengthened or repeated."""
    selected: dict[str, dict[str, str]] = {}
    cohorts: list[dict[str, object]] = []
    for filename, source, fixture in COHORTS:
        document = ElementTree.parse(ROOT / filename)
        cases = list(document.iter("testcase"))
        failures = sum(case.find("failure") is not None for case in cases)
        errors = sum(case.find("error") is not None for case in cases)
        skipped = sum(case.find("skipped") is not None for case in cases)
        passed = 0
        for case in cases:
            if any(case.find(tag) is not None for tag in ("failure", "error", "skipped")):
                continue
            passed += 1
            identifier = case.attrib["classname"].replace(".", "/") + ".py::" + case.attrib["name"]
            selected[identifier] = {
                "sourceXml": filename,
                "runtimeSourceCommit": source,
                "fixtureCommit": fixture,
            }
        cohorts.append(
            {
                "sourceXml": filename,
                "runtimeSourceCommit": source,
                "fixtureCommit": fixture,
                "originalSummary": {
                    "tests": len(cases),
                    "passed": passed,
                    "failures": failures,
                    "errors": errors,
                    "skipped": skipped,
                },
            }
        )
    for cohort in cohorts:
        filename = cohort["sourceXml"]
        cohort["selectedCaseIds"] = sorted(
            identifier for identifier, result in selected.items() if result["sourceXml"] == filename
        )
    current = sum(result["runtimeSourceCommit"] == "1828343" for result in selected.values())
    print(
        json.dumps(
            {
                "uniqueSuccessfulCases": len(selected),
                "finalRuntimeCases": current,
                "inheritedUnchangedCases": len(selected) - current,
                "cohorts": cohorts,
            },
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
