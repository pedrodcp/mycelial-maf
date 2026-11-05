"""Enforce the approved JOSE library boundary in each framework process.

This prevents accidental use of Authlib's deprecated JOSE implementation. It is
not a sandbox against trusted Python code that can mutate interpreter internals.
"""

from __future__ import annotations

import sys
from collections.abc import Sequence
from importlib import import_module
from importlib.abc import MetaPathFinder
from importlib.machinery import ModuleSpec
from types import ModuleType

LEGACY_JOSE_PACKAGE = "authlib.jose"


class _LegacyJoseImportError(ImportError):
    """Distinguish our fail-closed probe from an unrelated import failure."""


def is_legacy_jose(module_name: str) -> bool:
    """Recognise the prohibited package and every submodule without prefix confusion."""
    return module_name == LEGACY_JOSE_PACKAGE or module_name.startswith(f"{LEGACY_JOSE_PACKAGE}.")


class _LegacyJoseBlocker(MetaPathFinder):
    """Reject legacy imports before normal import finders can execute their code."""

    def find_spec(
        self,
        fullname: str,
        path: Sequence[str] | None = None,
        target: ModuleType | None = None,
    ) -> ModuleSpec | None:
        if is_legacy_jose(fullname):
            raise _LegacyJoseImportError(
                "Legacy JOSE is prohibited; use typed joserfc keys and operations."
            )
        return None


def install_legacy_jose_guard() -> None:
    """Fail startup on prior imports and prohibit later imports process-wide.

    SDK import installs the guard before any framework OAuth code is loaded.
    Future service entry points must import the package before loading adapters.
    Repeated installation rechecks loaded modules without adding another finder.
    """
    if not any(isinstance(finder, _LegacyJoseBlocker) for finder in sys.meta_path):
        sys.meta_path.insert(0, _LegacyJoseBlocker())
    if any(is_legacy_jose(name) for name in tuple(sys.modules)):
        raise _LegacyJoseImportError(
            "Legacy JOSE is prohibited; restart with only joserfc-backed code."
        )
    # A prior import can have resolved its spec before publishing sys.modules.
    # The public import protocol waits for that module's existing import lock.
    # Our finder blocks a fresh probe before legacy code executes. A prior load
    # that completes instead must fail SDK startup, even if its code already ran.
    try:
        import_module(LEGACY_JOSE_PACKAGE)
    except _LegacyJoseImportError:
        return
    raise _LegacyJoseImportError(
        "Legacy JOSE is prohibited; a concurrent import completed during startup."
    )
