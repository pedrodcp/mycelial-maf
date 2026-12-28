"""Build an offline service image from the locked runtime and approved binary driver.

Only public wheel/hash artifacts enter the isolated build context. No checkout,
configuration, secret file, socket or private runtime directory is sent to Docker.
This is a compatibility image; production native-driver/rootless qualification
remains part of the deployment/release gates.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import sys
import tomllib

from tools.identity_fixture import ROOT, pinned_image


def prepare_image(*, image: str = "mycelial-service-compat:local") -> str:
    """Download hash-verified wheels then build with network access disabled."""
    directory = ROOT / ".runtime/service-image"
    directory.mkdir(parents=True, exist_ok=True)
    wheels = directory / "wheels"
    wheels.mkdir(exist_ok=True)
    requirements = directory / "requirements.txt"
    run(
        [
            sys.executable,
            "-m",
            "uv",
            "export",
            "--frozen",
            "--no-dev",
            "--no-emit-project",
            "--output-file",
            str(requirements),
        ]
    )
    lock = tomllib.loads((ROOT / "uv.lock").read_text())
    binary = next(item for item in lock["package"] if item["name"] == "psycopg-binary")
    with requirements.open("a") as stream:
        hashes = " ".join(f"--hash={wheel['hash']}" for wheel in binary["wheels"])
        stream.write(f"\npsycopg-binary=={binary['version']} {hashes}\n")
    run(
        [
            sys.executable,
            "-m",
            "pip",
            "--isolated",
            "download",
            "--index-url",
            "https://pypi.org/simple",
            "--only-binary=:all:",
            "--require-hashes",
            "--dest",
            str(wheels),
            "--requirement",
            str(requirements),
        ]
    )
    run([sys.executable, "-m", "uv", "build", "--wheel", "--no-build-isolation"])
    artifact = next((ROOT / "dist").glob("mycelial_maf-*.whl"))
    shutil.copyfile(artifact, wheels / artifact.name)
    with requirements.open("a") as stream:
        stream.write(
            "mycelial-maf==0.1.0.dev0 --hash=sha256:"
            f"{hashlib.sha256(artifact.read_bytes()).hexdigest()}\n"
        )
    shutil.copyfile(ROOT / "deploy/Dockerfile.service", directory / "Dockerfile")
    run(
        [
            "docker",
            "build",
            "--network=none",
            "--build-arg",
            f"PYTHON_IMAGE={pinned_image('python:3.14.11-slim-bookworm')}",
            "--tag",
            image,
            str(directory),
        ]
    )
    manifest = {
        "pythonImage": pinned_image("python:3.14.11-slim-bookworm"),
        "wheelSha256": hashlib.sha256(artifact.read_bytes()).hexdigest(),
        "requirementsSha256": hashlib.sha256(requirements.read_bytes()).hexdigest(),
        "seccompSha256": hashlib.sha256(
            (ROOT / "deploy/seccomp-service.json").read_bytes()
        ).hexdigest(),
        "seccompSource": "https://github.com/moby/profiles/blob/6fe7deb1b9fb7c0397a4593480d7d22b9ee8caef/seccomp/default.json",
    }
    (ROOT / "build").mkdir(exist_ok=True)
    (ROOT / "build/service-image-manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return image


def run(arguments: list[str]) -> None:
    """Execute only operator-owned build commands, without streaming arbitrary logs."""
    result = subprocess.run(arguments, cwd=ROOT, capture_output=True, timeout=600, check=False)
    if result.returncode:
        stage = (
            "download"
            if "download" in arguments
            else "export"
            if "export" in arguments
            else "wheel"
            if "build" in arguments and "uv" in arguments
            else "container"
        )
        raise RuntimeError(f"service_image_{stage}_failed")


if __name__ == "__main__":
    prepare_image()
