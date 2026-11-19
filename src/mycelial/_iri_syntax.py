"""Defer jsonschema's IRI grammar until an ``iri``/``iri-reference`` value is checked.

``rfc3987_syntax`` builds three Earley parsers when imported, which costs seconds
of CPU. jsonschema imports it while loading its format checkers, so every
disposable validation helper paid that cost at startup and could exceed the
helper's fixed wall-clock bound even for schemas with no IRI formats.

This module installs a stand-in exposing the one function jsonschema uses. The
first call imports the real library and delegates to it, so IRI checking is
unchanged. The helper's CPU and address-space budgets deliberately exclude
trusted import work: before deferral it ran before the limits were set. During
the import the soft limits are raised to the hard limits chosen at startup, which
bound the allowance; afterwards each soft limit is set to its previous value plus
the measured import cost. CPU limits are whole seconds, so rounding the import
cost up can leave validation up to one further CPU second. The parent's fixed
5 s wall-clock timeout still bounds the helper; the CPU hard limit is only a cap.
"""

from __future__ import annotations

import importlib
import math
import resource
import sys
import types
from collections.abc import Callable

_REAL_NAME = "rfc3987_syntax"
# Trusted one-time import allowances; they bound the extension an IRI schema causes.
IMPORT_CPU_ALLOWANCE_SECONDS = 8
# The grammar import grows the address space by about 21 MiB on CPython 3.14.
IMPORT_ADDRESS_SPACE_ALLOWANCE_BYTES = 64 * 1048576

_delegate: Callable[..., bool] | None = None


def _address_space_bytes() -> int | None:
    """Return this process's virtual size where Linux exposes it, else None."""
    try:
        with open("/proc/self/status", encoding="ascii") as status:
            for line in status:
                if line.startswith("VmSize:"):
                    return int(line.split()[1]) * 1024
    except OSError:
        return None
    return None


def _settle(kind: int, previous_soft: int, spent: int) -> None:
    """Set a soft limit to its previous value plus a measured cost, capped at the hard limit."""
    _, hard = resource.getrlimit(kind)
    if previous_soft == resource.RLIM_INFINITY:
        resource.setrlimit(kind, (previous_soft, hard))
        return
    raised = previous_soft + max(spent, 0)
    if hard != resource.RLIM_INFINITY:
        raised = min(raised, hard)
    resource.setrlimit(kind, (raised, hard))


def _load() -> Callable[..., bool]:
    """Import the real module once, without charging its cost to validation."""
    global _delegate
    if _delegate is None:
        limits = {
            kind: resource.getrlimit(kind) for kind in (resource.RLIMIT_CPU, resource.RLIMIT_AS)
        }
        before = resource.getrusage(resource.RUSAGE_SELF)
        size_before = _address_space_bytes()
        # Lift each soft limit to its hard limit for the trusted import only, so the
        # import cannot be killed by SIGXCPU or fail allocation before it is measured.
        for kind, (_, hard) in limits.items():
            resource.setrlimit(kind, (hard, hard))
        try:
            # Replace the stand-in with the real module. An import failure propagates,
            # so the helper rejects the value rather than silently skipping the check.
            sys.modules.pop(_REAL_NAME, None)
            module = importlib.import_module(_REAL_NAME)
        finally:
            after = resource.getrusage(resource.RUSAGE_SELF)
            cpu = (after.ru_utime + after.ru_stime) - (before.ru_utime + before.ru_stime)
            size_after = _address_space_bytes()
            grown = (
                size_after - size_before
                if size_before is not None and size_after is not None
                else 0
            )
            _settle(resource.RLIMIT_CPU, limits[resource.RLIMIT_CPU][0], math.ceil(cpu))
            _settle(resource.RLIMIT_AS, limits[resource.RLIMIT_AS][0], grown)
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
