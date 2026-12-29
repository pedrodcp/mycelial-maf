"""Compile the strict assertion provider only against the pinned issuer's own jars.

Also builds the optimized issuer image that fixtures boot with ``start --optimized``.
Without it, every plain ``start`` repeats Keycloak's Quarkus build step, which made
the issuer boots most of each integration module's setup time.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Protocol
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]


class ContainerCommand(Protocol):
    """Expose only the owning fixture's bounded operator command adapter."""

    def __call__(self, *arguments: str, timeout: int = 120) -> str:
        """Run a fixture-owned container command with a bounded timeout."""
        ...


def qualified_java_tools() -> tuple[str, str, str]:
    """Return javac, jar and the exact compiler version, refusing any other compiler."""
    compiler = shutil.which("javac")
    archiver = shutil.which("jar")
    if compiler is None or archiver is None:
        raise RuntimeError("fixture_java_tools_missing")
    version = subprocess.run(
        [compiler, "--version"], capture_output=True, text=True, check=True, timeout=10
    ).stdout.strip()
    if version != "javac 21.0.13":
        raise RuntimeError("fixture_java_compiler_unqualified")
    return compiler, archiver, version


def build_provider(
    directory: Path, image: str, docker: ContainerCommand, containers: list[str]
) -> Path:
    """Copy the pinned issuer's own jars out of its image and compile against them."""
    source_container = f"mycelial-identity-build-{uuid4().hex}"
    containers.append(source_container)
    docker("create", "--name", source_container, image, "--help")
    vendor = directory / "vendor-jars"
    docker("cp", f"{source_container}:/opt/keycloak/lib/lib/main", str(vendor))
    return compile_provider(directory, vendor, image)


def compile_provider(directory: Path, vendor: Path, issuer: str) -> Path:
    """Build a deterministic provider without Maven or untracked dependency resolution."""
    compiler, archiver, version = qualified_java_tools()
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
        "keycloakImage": issuer,
        "providerSha256": hashlib.sha256(output.read_bytes()).hexdigest(),
        "classpath": [
            {"name": file.name, "sha256": hashlib.sha256(file.read_bytes()).hexdigest()}
            for file in sorted(vendor.glob("*.jar"))
        ],
    }
    (evidence / "identity-provider-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return output


# Bump when the image recipe below changes, so older cached images are not reused.
OPTIMIZED_RECIPE = "1"
OPTIMIZED_REPOSITORY = "mycelial-keycloak-optimized"
# Build-time options only. Runtime options (hostname, TLS, database URL and
# credentials, SPI settings) stay on each fixture's command line or config file.
BUILD_OPTIONS = ("--db=postgres",)
INPUT_LABEL = "org.mycelial.fixture.input-sha256"
MANIFEST_LABEL = "org.mycelial.fixture.provider-manifest"
_EVIDENCE = ROOT / "build/identity-provider-manifest.json"
# Per-process memo: pinned base reference -> verified optimized tag.
_optimized: dict[str, str] = {}


def optimized_input_digest(base_image: str, compiler_version: str) -> str:
    """Hash every input that determines the optimized image's contents.

    The provider jar is reproducible (fixed timestamps, pinned compiler and
    image-supplied classpath), so its sources stand in for the jar itself.
    """
    digest = hashlib.sha256()
    for part in (OPTIMIZED_RECIPE, base_image, compiler_version, *BUILD_OPTIONS):
        digest.update(part.encode() + b"\0")
    source = ROOT / "integrations/keycloak"
    for file in sorted(path for path in source.rglob("*") if path.is_file()):
        digest.update(file.relative_to(source).as_posix().encode() + b"\0")
        digest.update(hashlib.sha256(file.read_bytes()).digest())
    return digest.hexdigest()


def optimized_issuer_image(base_image: str, docker: ContainerCommand, containers: list[str]) -> str:
    """Return a local issuer image with the provider installed and Keycloak pre-built.

    The image is tagged by its input digest and reused across runs. Reuse requires
    the image's own input label to match, and rewrites the provider evidence
    manifest from the label so ``build/identity-provider-manifest.json`` always
    describes the provider actually booted. A local image can only be replaced by
    someone with container-engine access, which already grants host control.
    """
    if base_image in _optimized:
        return _optimized[base_image]
    _, _, version = qualified_java_tools()
    key = optimized_input_digest(base_image, version)
    tag = f"{OPTIMIZED_REPOSITORY}:{key[:32]}"
    labels = _image_labels(docker, tag)
    if labels is None or labels.get(INPUT_LABEL) != key or MANIFEST_LABEL not in labels:
        labels = _build_optimized(base_image, docker, containers, tag, key)
    _EVIDENCE.parent.mkdir(exist_ok=True)
    manifest = json.loads(labels[MANIFEST_LABEL])
    _EVIDENCE.write_text(json.dumps(manifest, indent=2) + "\n")
    _optimized[base_image] = tag
    return tag


def _image_labels(docker: ContainerCommand, tag: str) -> dict[str, str] | None:
    """Read a local image's labels, or None when the tag does not exist."""
    try:
        output = docker("image", "inspect", "--format", "{{json .Config.Labels}}", tag)
    except RuntimeError:
        return None
    labels = json.loads(output)
    return labels if isinstance(labels, dict) else None


def _build_optimized(
    base_image: str, docker: ContainerCommand, containers: list[str], tag: str, key: str
) -> dict[str, str]:
    """Compile the provider, then bake it and the build options into a new image."""
    with tempfile.TemporaryDirectory(prefix="mycelial-issuer-image-") as name:
        directory = Path(name)
        provider = build_provider(directory, base_image, docker, containers)
        manifest = _EVIDENCE.read_text()
        context = directory / "context"
        context.mkdir()
        shutil.copyfile(provider, context / provider.name)
        options = ", ".join(json.dumps(option) for option in BUILD_OPTIONS)
        (context / "Dockerfile").write_text(
            f"FROM {base_image}\n"
            f"COPY --chmod=0644 {provider.name} /opt/keycloak/providers/{provider.name}\n"
            f'RUN ["/opt/keycloak/bin/kc.sh", "build", {options}]\n'
        )
        # No network during the build: the base is pinned by digest and the
        # only added file is the locally compiled provider.
        docker(
            "build",
            "--network",
            "none",
            "--label",
            f"{INPUT_LABEL}={key}",
            "--label",
            f"{MANIFEST_LABEL}={json.dumps(json.loads(manifest), separators=(',', ':'))}",
            "--tag",
            tag,
            str(context),
            timeout=600,
        )
    labels = _image_labels(docker, tag)
    if labels is None or labels.get(INPUT_LABEL) != key:
        raise RuntimeError("fixture_issuer_image_build_failed")
    return labels
