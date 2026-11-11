"""Summarize preserved local reports without treating opt-in skips as passes."""

from pathlib import Path
import json
import xml.etree.ElementTree as ET

ROOT = Path(__file__).resolve().parent


def report(name: str) -> tuple[dict[str, int], list[str]]:
    """Count independently executed cases and keep their stable test identities."""
    cases = list(ET.parse(ROOT / name).getroot().iter("testcase"))
    failures = sum(case.find("failure") is not None for case in cases)
    errors = sum(case.find("error") is not None for case in cases)
    skipped = sum(case.find("skipped") is not None for case in cases)
    return dict(tests=len(cases), failures=failures, errors=errors, skipped=skipped,
                passed=len(cases)-failures-errors-skipped), [
        case.attrib["classname"] + "::" + case.attrib["name"] for case in cases
    ]


if __name__ == "__main__":
    native, _ = report("native-quality-final.xml")
    linux, _ = report("27-linux-quality.xml")
    components, names = report("27-components.xml")
    manifests = [json.loads((ROOT / name).read_text())
                 for name in ("native-manifest.json", "27-linux-manifest.json")]
    for manifest in manifests:
        assert manifest["sourceMatchesInstalled"]
    files = [{entry["path"]: entry["installedSha256"] for entry in manifest["files"]}
             for manifest in manifests]
    assert files[0] == files[1]
    hashes = [(ROOT / name).read_text().split()[0]
              for name in ("native-wheel.sha256", "27-linux-wheel.sha256")]
    assert hashes[0] == hashes[1]
    result = dict(
        ticket=27, date="2026-11-11", sourceCommit="42e05e2",
        reviewBase="7f9f731c8d6b05507fc34117a8a828405b86764c",
        scope="Installed requester-validation compatibility and owner inspection; not release qualification",
        configuration=dict(python="3.14.7", uv="0.13.7", vm="Ubuntu 24.04.5 ARM64",
            cpus=4, memoryGiB=6, diskGiB=32, postgres="17.11", keycloak="26.8.1",
            serviceImage="mycelial-validation-compat:local", validatorSeconds=2,
            additionalAttempts=1, decisionWorkerLimit=2, metadataBytes=65536,
            restrictedImage=json.loads((ROOT / "restricted-image-manifest.json").read_text())),
        nativeQuality=native, linuxQuality=linux, linuxComponents=components,
        componentCases=names, installedSourceAndResourceEntries=len(files[0]),
        nativeLinuxInstalledEntriesMatch=True, wheelSha256=hashes[0],
        nativeLinuxWheelsMatch=True,
        independentReview=dict(standardsFindings=0, specFindings=0),
        hostedActionsDispatched=False,
        remainingGates=json.loads((ROOT / "acceptance-mapping.json").read_text())["remainingGates"],
    )
    (ROOT / "qualification.json").write_text(json.dumps(result, indent=2)+"\n")
