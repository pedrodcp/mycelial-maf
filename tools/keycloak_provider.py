"""Compile the strict assertion provider only against the pinned issuer's own jars."""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
from pathlib import Path
from typing import Protocol
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


class ContainerCommand(Protocol):
    """Expose only the owning fixture's bounded operator command adapter."""

    def __call__(self, *arguments: str, timeout: int = 120) -> str:
        """Run a fixture-owned container command with a bounded timeout."""
        ...


def build_provider(
    directory: Path, image: str, docker: ContainerCommand, containers: list[str]
) -> Path:
    """Build a deterministic provider without Maven or untracked dependency resolution."""
    compiler = shutil.which("javac")
    archiver = shutil.which("jar")
    if compiler is None or archiver is None:
        raise RuntimeError("fixture_java_tools_missing")
    version = subprocess.run(
        [compiler, "--version"], capture_output=True, text=True, check=True, timeout=10
    ).stdout.strip()
    if version != "javac 21.0.13":
        raise RuntimeError("fixture_java_compiler_unqualified")
    source_container = f"mycelial-identity-build-{uuid4().hex}"
    containers.append(source_container)
    docker("create", "--name", source_container, image, "--help")
    vendor = directory / "vendor-jars"
    docker("cp", f"{source_container}:/opt/keycloak/lib/lib/main", str(vendor))
    classes = directory / "provider-classes"
    classes.mkdir()
    source = ROOT / "integrations/keycloak"
    arguments = [
        compiler,
        "--release",
        "21",
        "-proc:none",
        "-encoding",
        "UTF-8",
        "-Xlint:all",
        "-Werror",
        "-cp",
        str(vendor / "*"),
        "-d",
        str(classes),
    ]
    arguments.extend(str(file) for file in sorted((source / "src").rglob("*.java")))
    compilation = subprocess.run(arguments, capture_output=True, text=True, timeout=60, check=False)
    if compilation.returncode:
        # Only static Java source/compiler diagnostics; never fixture secrets or IdP logs.
        print(compilation.stderr[:6000])
        raise RuntimeError("fixture_issuer_extension_compile_failed")
    shutil.copytree(source / "META-INF", classes / "META-INF")
    output = directory / "mycelial-strict-private-key-jwt.jar"
    subprocess.run(
        [
            archiver,
            "--create",
            "--file",
            str(output),
            "--date=2026-11-05T00:00:00Z",
            "-C",
            str(classes),
            ".",
        ],
        capture_output=True,
        text=True,
        timeout=20,
        check=True,
    )
    evidence = ROOT / "build"
    evidence.mkdir(exist_ok=True)
    manifest = {
        "javaCompiler": version,
        "configuredJavaDistribution": "Temurin 21.0.13+9",
        "keycloakImage": image,
        "providerSha256": hashlib.sha256(output.read_bytes()).hexdigest(),
        "classpath": [
            {"name": file.name, "sha256": hashlib.sha256(file.read_bytes()).hexdigest()}
            for file in sorted(vendor.glob("*.jar"))
        ],
    }
    (evidence / "identity-provider-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return output
