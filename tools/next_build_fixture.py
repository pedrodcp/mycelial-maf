"""Build later service images for a drill, and run operator commands inside them.

A later image is the installed service image plus test-only schema revisions. Its code knows
the newest of them, as the image of a real later release does. Build it with no network.
"""

from __future__ import annotations

import subprocess
import tempfile
from pathlib import Path

from tools.schema_drill import write_revisions

_PACKAGE = "/usr/local/lib/python3.14/site-packages/mycelial/services"
_DOCKERFILE = """FROM {image}
USER 0:0
COPY v9*.py {package}/migrations/versions/
RUN sed -i "s/^SCHEMA_REVISION = .*/SCHEMA_REVISION = '{revision}'/" {package}/database.py
USER 10001:10001
"""


def build_next_image(image: str, name: str, *steps: str) -> tuple[str, str]:
    """Return the tag of the later image and its newest schema revision."""
    with tempfile.TemporaryDirectory(prefix="mycelial-next-") as directory:
        context = Path(directory)
        revision = write_revisions(context, *steps)[-1]
        for path in context.glob("v9*.py"):
            path.chmod(0o644)
        (context / "Dockerfile").write_text(
            _DOCKERFILE.format(image=image, package=_PACKAGE, revision=revision)
        )
        subprocess.run(
            ["docker", "build", "--network=none", "--quiet", "--tag", name, str(context)],  # noqa: S607
            check=True,
            capture_output=True,
            timeout=120,
        )
    return name, revision


def run_in_image(
    image: str, *arguments: str, directories: tuple[Path, ...], user: str
) -> subprocess.CompletedProcess[str]:
    """Run one ``mycelial`` command of this image with read-only operator files."""
    return subprocess.run(
        [  # noqa: S607
            "docker",
            "run",
            "--rm",
            "--network",
            "host",
            "--read-only",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges",
            "--user",
            user,
            *(item for path in directories for item in ("--volume", f"{path}:{path}:ro")),
            image,
            *arguments,
        ],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
