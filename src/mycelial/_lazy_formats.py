"""Defer the IRI grammar build that ``jsonschema`` triggers at import time.

``jsonschema._format`` eagerly imports ``rfc3987_syntax`` (via the
``format-nongpl`` extra), which builds a Lark grammar costing about 1.7 s per
process. Every schema check runs in a fresh, time-limited subprocess, so on
slower hosts that import alone could exhaust the 5 s limit. No bundled schema
uses the ``iri``/``iri-reference`` formats.

This installs a stand-in module that exposes the one function ``jsonschema``
imports and loads the real package on first use. Validation results are
unchanged: a schema that uses IRI formats still gets the real checker, and
pays the grammar cost only then.
"""

from __future__ import annotations

import importlib
import importlib.util
import sys
import threading
import types
from typing import Any

_NAME = "rfc3987_syntax"
_lock = threading.Lock()


class _LazyModule(types.ModuleType):
    """Stand-in that swaps itself for the real module on first attribute use."""

    def _load(self) -> types.ModuleType:
        with _lock:
            current = sys.modules.get(_NAME)
            if current is not None and current is not self:
                return current
            sys.modules.pop(_NAME, None)
            try:
                return importlib.import_module(_NAME)
            except BaseException:
                sys.modules[_NAME] = self
                raise

    def __getattr__(self, name: str) -> Any:
        # The import system probes dunders such as __spec__; they must not load.
        if name.startswith("__"):
            raise AttributeError(name)
        return getattr(self._load(), name)


def install() -> None:
    """Register the stand-in unless the real module is already loaded or absent."""
    if _NAME in sys.modules or importlib.util.find_spec(_NAME) is None:
        return
    stub = _LazyModule(_NAME)

    def is_valid_syntax(rule: str, value: str) -> bool:
        real = stub._load()
        return bool(real.is_valid_syntax(rule, value))

    stub.is_valid_syntax = is_valid_syntax  # type: ignore[attr-defined]
    sys.modules[_NAME] = stub
