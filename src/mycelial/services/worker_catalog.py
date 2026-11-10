"""Map exact owner registrations to finite operator-installed trusted-process handlers."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mycelial.launcher import InstalledContainer
from mycelial.policy import definition_reference
from mycelial.services.contracts import validate_record
from mycelial.services.settings import ServiceFault, _read_file
from mycelial.services.wire import decode_body
from mycelial.trusted_process import InstalledProcess


@dataclass(frozen=True)
class WorkerHandler:
    """Separate installed executable bytes from owner activation and task authority."""

    registration: dict[str, Any]
    process: InstalledProcess | InstalledContainer
    adapters: tuple[dict[str, str], ...]


class WorkerCatalog:
    """Load fixed local files without importing handlers into the control runtime."""

    def __init__(self, path: str | None, *, restricted: bool = False) -> None:
        """Default to no workers; reject ambiguous contracts and altered executable bytes."""
        self.handlers: dict[str, WorkerHandler] = {}
        self.decisions: dict[str, WorkerHandler] = {}
        if path is None:
            return
        body = decode_body(_read_file(Path(path), 1048576, private=False, integrity=True))
        if (
            set(body) != {"version", "handlers"}
            or type(body["version"]) is not int
            or body["version"] != 1
        ):
            raise ServiceFault("invalid_worker_catalog")
        entries = body["handlers"]
        if not isinstance(entries, list) or len(entries) > 64:
            raise ServiceFault("invalid_worker_catalog")
        for entry in entries:
            expected = (
                {"registration", "adapters"}
                if restricted
                else {"registration", "script", "adapters"}
            )
            if not isinstance(entry, dict) or set(entry) != expected:
                raise ServiceFault("invalid_worker_catalog")
            registration = entry["registration"]
            validate_record("HandlerRegistration", registration)
            if registration["handlerRef"] != definition_reference(registration):
                raise ServiceFault("invalid_worker_catalog")
            process: InstalledProcess | InstalledContainer
            if restricted:
                process = InstalledContainer(registration, "", "")
            else:
                script = entry["script"]
                if not isinstance(script, str) or not Path(script).is_absolute():
                    raise ServiceFault("invalid_worker_catalog")
                process = InstalledProcess(
                    Path(script), registration["imageDigest"].removeprefix("sha256:")
                )
            process.content()
            adapters = entry["adapters"]
            if not isinstance(adapters, list) or len(adapters) > 64:
                raise ServiceFault("invalid_worker_catalog")
            for adapter in adapters:
                validate_record("DefinitionRef", adapter)
            if registration["role"] != "capability":
                if adapters or "capabilityRef" in registration:
                    raise ServiceFault("invalid_worker_catalog")
                digest = registration["handlerRef"]["sha256"]
                if digest in self.decisions:
                    raise ServiceFault("invalid_worker_catalog")
                self.decisions[digest] = WorkerHandler(registration, process, ())
                continue
            digest = registration["capabilityRef"]["sha256"]
            if digest in self.handlers:
                raise ServiceFault("invalid_worker_catalog")
            self.handlers[digest] = WorkerHandler(registration, process, tuple(adapters))

    def select(self, reference: dict[str, Any]) -> WorkerHandler:
        """Select exact contract identity; no peer can select a command, module or profile."""
        handler = self.handlers.get(reference["sha256"])
        if handler is None or handler.registration["capabilityRef"] != reference:
            raise ServiceFault("installed_handler_unavailable", 403)
        return handler

    def decision(self, reference: dict[str, Any]) -> WorkerHandler:
        """Select only a complete installed decision identity, without action adapters."""
        validate_record("DefinitionRef", reference)
        handler = self.decisions.get(reference["sha256"])
        if handler is None or handler.registration["handlerRef"] != reference:
            raise ServiceFault("installed_handler_unavailable", 403)
        return handler
