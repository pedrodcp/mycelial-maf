"""Defer jsonschema's IRI grammar until an ``iri``/``iri-reference`` value is checked.

``rfc3987_syntax`` builds three Earley parsers when imported, which costs seconds
of CPU. jsonschema imports it while loading its format checkers, so every
disposable validation helper paid that cost at startup and could exceed the
helper's fixed wall-clock bound even for schemas with no IRI formats.

This module installs a stand-in exposing the one function jsonschema uses. The
first call imports the real library and delegates to it, so IRI checking is
unchanged. The helper's CPU budget deliberately excludes trusted import work:
before deferral it ran before the limit was set. The import CPU is therefore
added back to the soft limit, never beyond the hard limit chosen at startup.
"""

from __future__ import annotations

import importlib
import math
import resource
import sys
import types
from collections.abc import Callable

_REAL_NAME = "rfc3987_syntax"
# Trusted one-time import allowance; bounds the extension an IRI schema can cause.
IMPORT_CPU_ALLOWANCE_SECONDS = 8

_delegate: Callable[..., bool] | None = None


def _load() -> Callable[..., bool]:
    """Import the real module once, without charging its CPU to validation."""
    global _delegate
    if _delegate is None:
        before = resource.getrusage(resource.RUSAGE_SELF)
        # Replace the stand-in with the real module. An import failure propagates,
        # so the helper rejects the value rather than silently skipping the check.
        sys.modules.pop(_REAL_NAME, None)
        module = importlib.import_module(_REAL_NAME)
        after = resource.getrusage(resource.RUSAGE_SELF)
        spent = (after.ru_utime + after.ru_stime) - (before.ru_utime + before.ru_stime)
        soft, hard = resource.getrlimit(resource.RLIMIT_CPU)
        if soft != resource.RLIM_INFINITY:
            raised = soft + math.ceil(spent)
            if hard != resource.RLIM_INFINITY:
                raised = min(raised, hard)
            resource.setrlimit(resource.RLIMIT_CPU, (raised, hard))
        _delegate = module.is_valid_syntax
    return _delegate


def is_valid_syntax(term: str, value: str) -> bool:
    """Delegate to ``rfc3987_syntax.is_valid_syntax`` after loading it on first use."""
    return _load()(term=term, value=value)


def install() -> None:
    """Register the stand-in before jsonschema is imported in this process."""
    if _REAL_NAME in sys.modules:
        return
    stand_in = types.ModuleType(_REAL_NAME, __doc__)
    stand_in.is_valid_syntax = is_valid_syntax  # type: ignore[attr-defined]
    sys.modules[_REAL_NAME] = stand_in
