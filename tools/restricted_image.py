"""Extend the cached locked compatibility image with current wheel and hostile fixture.

No checkout, credentials or engine socket enters the image. This fixture is not
the production owner catalog; operators install their own reviewed images.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from tools.identity_fixture import ROOT


def prepare_image(socket: Path) -> str:
    """Build offline with a cached base image and record the resulting immutable ID."""
    command = ["/usr/bin/docker", "--host", f"unix://{socket}"]
    base = subprocess.run(
        [*command, "image", "inspect", "mycelial-workers-compat:local", "--format", "{{.Id}}"],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    ).stdout.strip()
    subprocess.run(
        [sys.executable, "-m", "uv", "build", "--wheel", "--no-build-isolation"],
        check=True,
        timeout=60,
    )
    wheel = next((ROOT / "dist").glob("mycelial_maf-*.whl"))
    pinned_base = "mycelial-frozen-base:" + base.removeprefix("sha256:")
    subprocess.run([*command, "tag", base, pinned_base], check=True, timeout=10)
    with tempfile.TemporaryDirectory(prefix="mycelial-restricted-image-") as name:
        directory = Path(name)
        shutil.copyfile(wheel, directory / wheel.name)
        shutil.copyfile(ROOT / "tools/restricted_fixture_handler.py", directory / "fixture.py")
        (directory / "fixture.py").chmod(0o444)
        shutil.copyfile(ROOT / "tools/hostile_handler.py", directory / "hostile_handler.py")
        (directory / "hostile_handler.py").chmod(0o444)
        (directory / "Dockerfile").write_text(
            f"FROM {pinned_base}\nUSER 0:0\nCOPY {wheel.name} /wheel.whl\n"
            f"RUN mv /wheel.whl /{wheel.name} && python -m pip install "
            f"--no-index --no-deps --force-reinstall /{wheel.name} && rm /{wheel.name}\n"
            "COPY fixture.py hostile_handler.py /\nUSER 65532:65532\n"
        )
        subprocess.run(
            [
                *command,
                "build",
                "--network=none",
                "--pull=false",
                "--tag",
                "mycelial-restricted-compat:local",
                str(directory),
            ],
            check=True,
            timeout=180,
            stdout=subprocess.DEVNULL,
        )
    identifier = subprocess.run(
        [*command, "image", "inspect", "mycelial-restricted-compat:local", "--format", "{{.Id}}"],
        check=True,
        capture_output=True,
        text=True,
        timeout=10,
    ).stdout.strip()
    (ROOT / "build").mkdir(exist_ok=True)
    (ROOT / "build/restricted-image-manifest.json").write_text(
        json.dumps(
            {
                "baseImage": base,
                "image": identifier,
                "wheelSha256": hashlib.sha256(wheel.read_bytes()).hexdigest(),
                "handlerSha256": hashlib.sha256(
                    (ROOT / "tools/restricted_fixture_handler.py").read_bytes()
                ).hexdigest(),
                "attacksSha256": hashlib.sha256(
                    (ROOT / "tools/hostile_handler.py").read_bytes()
                ).hexdigest(),
            },
            indent=2,
        )
        + "\n"
    )
    return identifier


if __name__ == "__main__":
    print(prepare_image(Path(os.environ["MYCELIAL_ROOTLESS_SOCKET"])))
