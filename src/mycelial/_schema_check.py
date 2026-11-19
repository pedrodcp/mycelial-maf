"""Run schema-definition and instance checks in a disposable, resource-bounded subprocess.

Input is public schema data, never a handler/module name or executable expression.
The parent supplies no credential environment. This is validation resource control,
not a sandbox for arbitrary code or a capability execution worker.
"""

from __future__ import annotations

import json
import math
import resource
import sys
from typing import Any

from mycelial import _iri_syntax

# Must run before jsonschema loads its format checkers; see _iri_syntax.
_iri_syntax.install()

# These imports must follow the deferred IRI stand-in above.
from jsonschema import Draft202012Validator, FormatChecker  # noqa: E402
from referencing import Registry, Resource  # noqa: E402
from referencing.jsonschema import DRAFT202012  # noqa: E402

DIALECT = "https://json-schema.org/draft/2020-12/schema"


def _check(schema: Any) -> None:
    Draft202012Validator.check_schema(schema)
    document = Resource.from_contents(schema, default_specification=DRAFT202012)
    # An explicit empty Registry has no remote retriever; crawl only bundled data.
    registry = Registry().with_resource("urn:mycelial:schema", document).crawl()
    pending = [(schema, registry.resolver("urn:mycelial:schema"))]
    maps = ("$defs", "properties", "patternProperties", "dependentSchemas")
    singles = (
        "additionalProperties",
        "unevaluatedProperties",
        "propertyNames",
        "items",
        "contains",
        "unevaluatedItems",
        "if",
        "then",
        "else",
        "not",
        "contentSchema",
    )
    arrays = ("allOf", "anyOf", "oneOf", "prefixItems")
    while pending:
        current, resolver = pending.pop()
        if not isinstance(current, dict):
            continue
        if current.get("$schema", DIALECT) != DIALECT:
            raise ValueError
        if "$id" in current:
            resolver = resolver.in_subresource(
                Resource.from_contents(current, default_specification=DRAFT202012)
            )
        for field in ("$ref", "$dynamicRef"):
            if field in current:
                reference = current[field]
                if not isinstance(reference, str) or not reference.startswith("#"):
                    raise ValueError
                resolver.lookup(reference)
        for field in maps:
            if isinstance(current.get(field), dict):
                pending.extend((child, resolver) for child in current[field].values())
        pending.extend((current[field], resolver) for field in singles if field in current)
        for field in arrays:
            if isinstance(current.get(field), list):
                pending.extend((child, resolver) for child in current[field])


def main() -> int:
    """Emit only a fixed result; parsing/regex/metadata failures never print peer data."""
    # RLIMIT_CPU counts interpreter/import startup too. Allow one further CPU
    # second, rounded up to the kernel's integral-second granularity.
    usage = resource.getrusage(resource.RUSAGE_SELF)
    cpu_limit = math.ceil(usage.ru_utime + usage.ru_stime + 1)
    # The hard limit leaves room only for the trusted one-time IRI grammar import,
    # which _iri_syntax adds back to the soft limit; validation keeps its 1 s budget.
    resource.setrlimit(
        resource.RLIMIT_CPU,
        (cpu_limit, cpu_limit + _iri_syntax.IMPORT_CPU_ALLOWANCE_SECONDS),
    )
    if sys.platform.startswith("linux"):
        # The parent selects libc malloc before startup so allocator reservations
        # cannot evade or exhaust this fixed address-space budget before parsing.
        # The hard limit adds only the trusted IRI grammar import allowance, which
        # _iri_syntax charges back to the soft limit by its measured growth.
        address_space = 256 * 1048576
        resource.setrlimit(
            resource.RLIMIT_AS,
            (address_space, address_space + _iri_syntax.IMPORT_ADDRESS_SPACE_ALLOWANCE_BYTES),
        )
    try:
        limit = 17040384 if sys.argv[1:] == ["--large-instance"] else 1048576
        value = sys.stdin.buffer.read(limit + 1)
        if len(value) > limit:
            return 1
        schemas = json.loads(value)
        if isinstance(schemas, dict) and set(schemas) == {"schema", "instance"}:
            schema = schemas["schema"]
            _check(schema)
            Draft202012Validator(
                schema, registry=Registry(), format_checker=FormatChecker()
            ).validate(schemas["instance"])
            return 0
        if limit != 1048576:
            return 1
        if not isinstance(schemas, list) or not 1 <= len(schemas) <= 4:
            return 1
        for schema in schemas:
            _check(schema)
        return 0
    except MemoryError:
        return 2
    except Exception:
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
