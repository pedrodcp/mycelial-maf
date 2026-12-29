"""Write the result files of a local operator command into one new private directory."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import rfc8785

from mycelial.services.settings import ServiceFault


def write_outputs(directory: Path, files: dict[str, Any], *, exists: str = "output_exists") -> None:
    """Create a new private directory and durably write each file exactly once.

    Files are created relative to the new directory's descriptor, so a path swap
    cannot redirect them. A failure leaves the partial directory for the operator
    to inspect; it is never reused because creation requires a new path.
    """
    try:
        directory.mkdir(mode=0o700)
    except FileExistsError:
        raise ServiceFault(exists, 400) from None
    folder = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fchmod(folder, 0o700)
        for name, value in files.items():
            descriptor = os.open(
                name,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=folder,
            )
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(rfc8785.dumps(value))
                stream.flush()
                os.fsync(stream.fileno())
        os.fsync(folder)
    finally:
        os.close(folder)
