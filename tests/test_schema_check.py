"""Keep the bounded schema helper fast without weakening IRI format checks."""

from __future__ import annotations

import json
import subprocess
import sys

import pytest

from mycelial.schema_validation import validate_instance, validate_schemas
from mycelial.services.settings import ServiceFault

# Runs the real helper entry point's imports in a fresh interpreter, then reports
# whether the expensive IRI grammar modules were loaded before any IRI check.
_IMPORT_PROBE = """
import json, sys
import mycelial._schema_check as helper
helper._check({"type": "object", "properties": {"a": {"type": "string"}}})
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry
Draft202012Validator(
    {"type": "string", "format": "uri"}, registry=Registry(), format_checker=FormatChecker()
).validate("https://example.test/a")
print(json.dumps({name: name in sys.modules for name in ("rfc3987_syntax.syntax_helpers", "lark")}))
"""


def test_helper_defers_iri_grammar_until_an_iri_format_is_checked() -> None:
    """Building three Earley parsers at every helper start can exceed its 5 s bound."""
    result = subprocess.run(
        [sys.executable, "-I", "-c", _IMPORT_PROBE],
        capture_output=True,
        text=True,
        timeout=30,
        check=True,
    )
    assert json.loads(result.stdout) == {"rfc3987_syntax.syntax_helpers": False, "lark": False}


@pytest.mark.parametrize("format_name", ["iri", "iri-reference"])
def test_iri_formats_remain_enforced_by_the_real_helper(format_name: str) -> None:
    """Deferral must not disable checking: valid IRIs pass and malformed ones fail."""
    schema = {"type": "string", "format": format_name}
    validate_instance(schema, "https://example.test/été")
    with pytest.raises(ServiceFault) as error:
        validate_instance(schema, "https://exa mple.test/<bad>")
    assert error.value.code == "invalid_request"


def test_schema_definitions_still_validate_without_iri_use() -> None:
    """Ordinary schema-definition checks keep their exact accept/reject outcome."""
    validate_schemas([{"type": "object", "required": ["a"]}])
    with pytest.raises(ServiceFault) as error:
        validate_schemas([{"type": 12}])
    assert error.value.code == "invalid_request"


# Reproduces the helper's limits with almost all of the soft CPU second spent, then
# checks an IRI. The trusted grammar import must not be killed by SIGXCPU, and both
# soft limits must settle at their previous value plus the measured import cost.
_LIMIT_PROBE = """
import json, math, resource, time
import mycelial._schema_check  # installs the deferred IRI stand-in
from mycelial import _iri_syntax
usage = resource.getrusage(resource.RUSAGE_SELF)
soft = math.ceil(usage.ru_utime + usage.ru_stime + 1)
hard = soft + _iri_syntax.IMPORT_CPU_ALLOWANCE_SECONDS
resource.setrlimit(resource.RLIMIT_CPU, (soft, hard))
address = 256 * 1048576
address_hard = address + _iri_syntax.IMPORT_ADDRESS_SPACE_ALLOWANCE_BYTES
resource.setrlimit(resource.RLIMIT_AS, (address, address_hard))
while True:
    used = resource.getrusage(resource.RUSAGE_SELF)
    if used.ru_utime + used.ru_stime >= soft - 0.3:
        break
valid = _iri_syntax.is_valid_syntax("iri", "https://example.test/a")
cpu_soft, cpu_hard = resource.getrlimit(resource.RLIMIT_CPU)
as_soft, as_hard = resource.getrlimit(resource.RLIMIT_AS)
print(json.dumps({
    "valid": valid,
    "cpuRaised": soft < cpu_soft <= cpu_hard == hard,
    "addressRaised": address < as_soft <= as_hard == address_hard,
}))
"""


@pytest.mark.skipif(not sys.platform.startswith("linux"), reason="measures /proc address space")
def test_iri_import_survives_a_nearly_spent_cpu_budget_and_charges_back_its_cost() -> None:
    result = subprocess.run(
        [sys.executable, "-I", "-c", _LIMIT_PROBE],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert result.returncode == 0, (result.returncode, result.stderr[-2000:])
    assert json.loads(result.stdout) == {"valid": True, "cpuRaised": True, "addressRaised": True}
