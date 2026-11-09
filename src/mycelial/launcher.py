"""Select only operator-installed images and profiles at the launcher boundary.

The catalog is not supplied by an agent. Exact registrations are independently
activated by the agent owner; installation alone does not authorise a task.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

from mycelial.policy import definition_reference
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import decode_body


@dataclass(frozen=True)
class InstalledContainer:
    """Pin image bytes, a script inside that image, and the fixed confinement wrapper."""

    registration: dict[str, Any]
    python: str
    script: str

    def content(self) -> bytes:
        """Match installed-handler verification without loading executable code locally."""
        return b""


class LauncherCatalog:
    """Reject general engine commands, host paths, mounts and resource overrides."""

    def __init__(self, path: Path) -> None:
        """Read a finite integrity-protected owner catalog, never peer-selected paths."""
        body = decode_body(_read_file(path, 1048576, private=False, integrity=True))
        self.handlers: dict[str, InstalledContainer] = {}
        if (
            set(body) != {"version", "handlers"}
            or type(body["version"]) is not int
            or body["version"] != 1
            or not isinstance(body["handlers"], list)
            or not 1 <= len(body["handlers"]) <= 64
        ):
            raise ServiceFault("invalid_launcher_catalog")
        for entry in body["handlers"]:
            if not isinstance(entry, dict) or set(entry) != {"registration", "python", "script"}:
                raise ServiceFault("invalid_launcher_catalog")
            registration = entry["registration"]
            validate_record("HandlerRegistration", registration)
            if registration["handlerRef"] != definition_reference(registration):
                raise ServiceFault("invalid_launcher_catalog")
            for key in ("python", "script"):
                value = entry[key]
                if (
                    not isinstance(value, str)
                    or not value.startswith("/")
                    or len(value) > 256
                    or any(part in {"..", "."} for part in value.split("/"))
                    or str(PurePosixPath(value)) != value
                    or any(character in value for character in "\x00\r\n")
                ):
                    raise ServiceFault("invalid_launcher_catalog")
            digest = registration["handlerRef"]["sha256"]
            if digest in self.handlers:
                raise ServiceFault("invalid_launcher_catalog")
            self.handlers[digest] = InstalledContainer(
                registration, entry["python"], entry["script"]
            )

    def select(self, job: dict[str, Any]) -> InstalledContainer:
        """Require exact handler/profile/role/contract identities, not a digest alone."""
        validate_record("WorkerJob", job)
        handler = self.handlers.get(job["handlerRef"]["sha256"])
        if handler is None:
            raise ServiceFault("installed_handler_unavailable", 403)
        registration = handler.registration
        if (
            job["handlerRef"] != registration["handlerRef"]
            or job["launchProfileRef"] != registration["launchProfileRef"]
            or job["role"] != registration["role"]
            or (
                job["role"] == "capability"
                and job.get("contractRef") != registration["capabilityRef"]
            )
        ):
            raise ServiceFault("installed_handler_unavailable", 403)
        return handler
