"""Verify the complete specification handoff without starting application work.

Passing means design artifacts agree. It does not report runtime, cryptographic,
container, database, API, load or release gates as implemented/passing.
"""

from __future__ import annotations

import re
from pathlib import Path

from verify import strict_loads, verify
from verify_api import verify_api
from verify_data import verify_data
from verify_execution import verify_execution
from verify_identity import verify_identity
from verify_policy import verify_policy

ROOT = Path(__file__).resolve().parents[3]
FRAMEWORK = ROOT / ".scratch/framework"


def read_json(path: Path) -> dict:
    return strict_loads(path.read_text(encoding="utf-8"))


def verify_handoff() -> None:
    spec = (FRAMEWORK / "spec.md").read_text(encoding="utf-8")
    readiness = read_json(FRAMEWORK / "readiness.json")
    trace = read_json(FRAMEWORK / "traceability.json")
    requirements = re.findall(r"\*\*([A-Z]\d+):\*\*", spec)
    acceptance = re.findall(r"^\| (A\d+) \|", spec, re.M)
    for values, label in ((requirements, "requirement"), (acceptance, "acceptance")):
        if len(values) != len(set(values)):
            raise ValueError(f"Duplicate {label} ID")
    if {item["id"] for item in trace["requirements"]} != set(requirements):
        raise ValueError("Requirement trace coverage diverged")
    if {item["id"] for item in trace["acceptance"]} != set(acceptance):
        raise ValueError("Acceptance trace coverage diverged")
    families = {item["id"]: item for item in trace["testFamilies"]}
    if any(item["status"] != "planned" for item in families.values()):
        raise ValueError("A future runtime test family was reported as executed")
    for requirement in trace["requirements"]:
        if not requirement["acceptanceIds"] or not set(
            requirement["acceptanceIds"]
        ) <= set(acceptance):
            raise ValueError("Requirement has missing/undefined acceptance coverage")
    for criterion in trace["acceptance"]:
        if not criterion["testFamilies"] or not set(criterion["testFamilies"]) <= set(
            families
        ):
            raise ValueError("Acceptance check has missing/undefined test coverage")
        for name in criterion["testFamilies"]:
            if criterion["id"] not in families[name]["acceptanceIds"]:
                raise ValueError("Forward/reverse acceptance/test mapping diverged")
    for family in families.values():
        if not (FRAMEWORK / family["procedure"]).is_file():
            raise ValueError("Test procedure missing")
        if not set(family["acceptanceIds"]) <= set(acceptance):
            raise ValueError("Test family names an undefined acceptance ID")
    if not readiness["specificationReady"] or readiness["openBlockingDecisions"]:
        raise ValueError("Specification readiness still has unresolved decisions")
    if (
        readiness["applicationImplemented"]
        or readiness["releaseReady"]
        or readiness["runtimeTestEvidence"] != "not_run"
    ):
        raise ValueError(
            "Specification handoff overclaims implementation/release evidence"
        )
    if readiness["requirements"] != len(requirements) or readiness[
        "acceptanceChecks"
    ] != len(acceptance):
        raise ValueError("Readiness counts diverged")
    expected_packages = {f"Q{number}" for number in range(1, 8)}
    if {item["id"] for item in readiness["packages"]} != expected_packages:
        raise ValueError("Incomplete design package closure")
    if any(item["designStatus"] != "closed" for item in readiness["packages"]):
        raise ValueError("A design package is still open")
    if set(re.findall(r"^\| (Q\d+) \|", spec, re.M)) != expected_packages:
        raise ValueError("Specification package index incomplete")
    milestones = readiness["milestones"]
    if len(milestones) != 7 or any(
        item["status"] != "not_started" for item in milestones
    ):
        raise ValueError("Implementation milestone status overclaims progress")
    tickets = sorted((FRAMEWORK / "issues").glob("[0-9][0-9]-*.md"))
    if len(tickets) != 7:
        raise ValueError("Implementation ticket map incomplete")
    ticket_ids = {path.name[:2] for path in tickets}
    for ticket in tickets:
        text = ticket.read_text(encoding="utf-8")
        if (
            "Status: ready-for-agent" not in text
            or "Execution: Not started." not in text
        ):
            raise ValueError("Milestone ticket status is inconsistent")
        dependency_text = re.search(r"^Blocked by: (.+)$", text, re.M).group(1)
        dependencies = [] if dependency_text == "none" else dependency_text.split(", ")
        if not set(dependencies) <= ticket_ids or any(
            item >= ticket.name[:2] for item in dependencies
        ):
            raise ValueError("Milestone dependencies are missing or cyclic")
    print(
        f"Handoff verified: {len(requirements)} requirements, {len(acceptance)} acceptance checks, "
        f"{len(families)} planned test families, seven unstarted milestones; no open design decisions."
    )


def verify_documents() -> None:
    files = [
        ROOT / name
        for name in ("README.md", "CONTRIBUTING.md", "AGENTS.md", "GLOSSARY.md")
    ]
    for directory in (ROOT / "docs", ROOT / ".scratch"):
        files.extend(
            path
            for path in directory.rglob("*")
            if path.is_file() and "__pycache__" not in path.parts
        )
    for path in files:
        if not path.resolve().is_relative_to(ROOT):
            raise ValueError("Documentation escapes repository root")
        if path.suffix not in (".md", ".py", ".json", ".toml", ".txt", ".csv"):
            continue
        content = path.read_text(encoding="utf-8")
        if not content.endswith("\n") or any(
            line != line.rstrip() for line in content.splitlines()
        ):
            raise ValueError(f"Document formatting error: {path.relative_to(ROOT)}")
        # Patterns are assembled so this checker does not flag its own source.
        secret_pattern = (
            r"BEGIN .*PRIVATE" + r" KEY|gh[pousr]_[A-Za-z0-9]{20,}|AKIA[0-9A-Z]{16}"
        )
        if re.search(secret_pattern, content) or ("/" + "Users/") in content:
            raise ValueError(
                f"Credential/machine-path pattern: {path.relative_to(ROOT)}"
            )
        if path.suffix == ".json":
            strict_loads(content)
        if path.suffix == ".md":
            for target in re.findall(r"\]\(([^)]+)\)", content):
                if target.startswith(("https://", "http://", "mailto:", "#")):
                    continue
                resolved = (path.parent / target.split("#")[0]).resolve()
                if not resolved.is_relative_to(ROOT) or not resolved.exists():
                    raise ValueError(
                        f"Broken local link: {path.relative_to(ROOT)}: {target}"
                    )
    print(
        f"Local documentation links, strict JSON, formatting and source hygiene checked in {len(files)} files."
    )


def main() -> None:
    for check in (
        verify,
        verify_execution,
        verify_identity,
        verify_policy,
        verify_data,
        verify_api,
        verify_handoff,
        verify_documents,
    ):
        check()
    print(
        "Specification ready. Application implementation and all runtime/release gates remain pending."
    )


if __name__ == "__main__":
    main()
