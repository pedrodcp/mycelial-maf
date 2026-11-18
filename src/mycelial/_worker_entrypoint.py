"""Apply trusted-development process bounds before loading installed handler code."""

from __future__ import annotations

import resource
import runpy
import sys


def main() -> None:
    """Keep crash dumps and large files out of the job directory; claim no host sandbox."""
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    resource.setrlimit(resource.RLIMIT_FSIZE, (16777216, 16777216))
    if sys.platform.startswith("linux"):
        resource.setrlimit(resource.RLIMIT_AS, (256 * 1048576, 256 * 1048576))
    if len(sys.argv) == 3 and sys.argv[2] == "--decision":
        from mycelial.worker_channel import prepare_decision_channel

        prepare_decision_channel()
    else:
        from pathlib import Path

        from mycelial import worker_channel

        # The job directory is cwd; staged artifacts are its sibling. Resolve
        # now, before handler code can change directory.
        worker_channel.ARTIFACT_ROOT = Path.cwd().parent / "artifacts"
    runpy.run_path(sys.argv[1], run_name="__main__")


if __name__ == "__main__":
    main()
