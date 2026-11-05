"""Enforce the approved JOSE library boundary in each framework process.

This prevents accidental use of Authlib's deprecated JOSE implementation. It is
not a sandbox against trusted Python code that can mutate interpreter internals.
"""

from __future__ import annotations

import sys
from collections.abc import Sequence
from importlib.abc import MetaPathFinder
from importlib.machinery import ModuleSpec
from types import ModuleType


def is_legacy_jose(module_name: str) -> bool:
    """Recognise the prohibited package and every submodule without prefix confusion."""
    return module_name == "authlib.jose" or module_name.startswith("authlib.jose.")


class _LegacyJoseBlocker(MetaPathFinder):
    """Reject legacy imports before normal import finders can execute their code."""

    def find_spec(
        self,
        fullname: str,
        path: Sequence[str] | None = None,
        target: ModuleType | None = None,
    ) -> ModuleSpec | None:
        if is_legacy_jose(fullname):
            raise ImportError("Legacy JOSE is prohibited; use typed joserfc keys and operations.")
        return None


def install_legacy_jose_guard() -> None:
    """Fail startup on prior imports and prohibit later imports process-wide.

    SDK import installs the guard before any framework OAuth code is loaded.
    Future service entry points must import the package before loading adapters.
    Repeated installation rechecks loaded modules without adding another finder.
    """
    if any(is_legacy_jose(name) for name in tuple(sys.modules)):
        raise ImportError("Legacy JOSE is prohibited; restart with only joserfc-backed code.")
    if not any(isinstance(finder, _LegacyJoseBlocker) for finder in sys.meta_path):
        sys.meta_path.insert(0, _LegacyJoseBlocker())
