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
    runpy.run_path(sys.argv[1], run_name="__main__")


if __name__ == "__main__":
    main()
