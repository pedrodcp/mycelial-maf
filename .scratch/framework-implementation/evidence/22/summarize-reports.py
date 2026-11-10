"""Report latest outcomes without replacing or hiding original failed JUnit reports."""

import json
from pathlib import Path
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parent
REPORTS = (
    "linux/22-reassessment.xml",
    "linux/22-regression.xml",
    "linux/22-delivery-final.xml",
)
latest = {}
raw = []
for name in REPORTS:
    cases = ET.parse(ROOT / name).findall(".//testcase")
    counts = {"passed": 0, "failed": 0, "skipped": 0}
    for case in cases:
        outcome = "passed"
        if case.find("failure") is not None or case.find("error") is not None:
            outcome = "failed"
        elif case.find("skipped") is not None:
            outcome = "skipped"
        counts[outcome] += 1
        key = (case.attrib["classname"], case.attrib["name"])
        latest[key] = {"class": key[0], "name": key[1], "outcome": outcome, "report": name}
    raw.append({"report": name, "tests": len(cases), **counts})
assert len(latest) == 49
assert all(case["outcome"] == "passed" for case in latest.values())
summary = {"rawReports": raw, "latestPassed": len(latest),
           "latestCases": [latest[key] for key in sorted(latest)]}
(ROOT / "test-results.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps({"rawReports": raw, "latestPassed": len(latest)}, indent=2))
