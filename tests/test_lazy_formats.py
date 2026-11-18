"""Schema-check startup avoids the IRI grammar build without changing results."""

from __future__ import annotations

import subprocess
import sys

PROBE = """
import sys, time
started = time.monotonic()
import mycelial
from jsonschema import Draft202012Validator, FormatChecker
loaded = type(sys.modules["rfc3987_syntax"]).__name__ != "_LazyModule"
check = Draft202012Validator({"format": "iri"}, format_checker=FormatChecker())
ok, bad = check.is_valid("https://example.org/a"), check.is_valid("http://[bad")
print(loaded, ok, bad, type(sys.modules["rfc3987_syntax"]).__name__ != "_LazyModule")
"""


def test_iri_grammar_loads_only_when_an_iri_format_is_checked() -> None:
    result = subprocess.run(
        [sys.executable, "-I", "-c", PROBE], capture_output=True, text=True, timeout=60
    )
    assert result.returncode == 0, result.stderr
    loaded_at_import, valid, invalid, loaded_after = result.stdout.split()
    assert loaded_at_import == "False"
    assert (valid, invalid) == ("True", "False")  # real checker semantics preserved
    assert loaded_after == "True"
