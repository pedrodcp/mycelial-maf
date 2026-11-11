"""Aggregate only actual Linux case outcomes, retaining corrected earlier failures."""

import json
import xml.etree.ElementTree as ET
from pathlib import Path

root = Path(__file__).parent
reports = [
    "24-first-green.xml", "24-expression-failure.xml", "24-blocker-failure.xml",
    "24-public-fault-code.xml", "24-standing.xml", "24-inherited-window.xml",
    "24-allocations-final.xml", "24-regression.xml",
]
history = []
latest = {}
for filename in reports:
    path = root / filename
    if not path.exists():
        raise SystemExit(f"missing_required_report:{filename}")
    for case in ET.parse(path).getroot().iter("testcase"):
        status = "failed" if case.find("failure") is not None or case.find("error") is not None else (
            "skipped" if case.find("skipped") is not None else "passed"
        )
        item = {"case": case.attrib["classname"] + "::" + case.attrib["name"],
                "report": filename, "status": status}
        history.append(item)
        if status != "skipped":
            latest[item["case"]] = item
result = {
    "scope": "Linux PostgreSQL/Keycloak compatibility components; not integrated release qualification",
    "distinctCases": len(latest),
    "latestPassing": sum(item["status"] == "passed" for item in latest.values()),
    "latestFailing": sum(item["status"] == "failed" for item in latest.values()),
    "history": history,
    "latest": list(latest.values()),
}
(root / "test-results.json").write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps({key: value for key, value in result.items() if key not in {"history", "latest"}}))
raise SystemExit(1 if result["latestFailing"] else 0)
