"""Reject legacy JOSE imports without executing the inspected Python source."""

from __future__ import annotations

import argparse
import ast
from pathlib import Path

from mycelial.security import is_legacy_jose

ROOT = Path(__file__).resolve().parents[1]
MAX_SOURCE_BYTES = 1024 * 1024


def forbidden_lines(source: str) -> list[int]:
    """Find direct imports and literal dynamic imports, including common aliases.

    Computed module names cannot be proven safe by AST inspection; the runtime
    import guard supplies that boundary. Source strings in fixtures are not code.
    """
    tree = ast.parse(source)
    dynamic_names = {"__import__"}
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "importlib":
            dynamic_names.update(
                alias.asname or alias.name for alias in node.names if alias.name == "import_module"
            )
    forbidden: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            if any(is_legacy_jose(alias.name) for alias in node.names):
                forbidden.add(node.lineno)
        elif isinstance(node, ast.ImportFrom):
            if is_legacy_jose(node.module or "") or (
                node.module == "authlib"
                and any(alias.name in {"jose", "*"} for alias in node.names)
            ):
                forbidden.add(node.lineno)
        elif isinstance(node, ast.Call):
            function = node.func
            dynamic = (isinstance(function, ast.Name) and function.id in dynamic_names) or (
                isinstance(function, ast.Attribute) and function.attr == "import_module"
            )
            arguments = list(node.args)
            arguments.extend(keyword.value for keyword in node.keywords if keyword.arg == "name")
            if dynamic and arguments:
                name = arguments[0]
                if isinstance(name, ast.Constant) and isinstance(name.value, str):
                    if is_legacy_jose(name.value):
                        forbidden.add(node.lineno)
    return sorted(forbidden)


def main() -> int:
    """Scan selected files or the framework, tests and tools by default."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", type=Path)
    arguments = parser.parse_args()
    paths = arguments.paths or [ROOT / name for name in ("src", "tests", "tools")]
    failed = False
    for path in paths:
        files = sorted(path.rglob("*.py")) if path.is_dir() else [path]
        for file in files:
            try:
                if file.is_symlink() or file.stat().st_size > MAX_SOURCE_BYTES:
                    raise ValueError("Unsafe source file")
                lines = forbidden_lines(file.read_text(encoding="utf-8"))
            except OSError, UnicodeError, SyntaxError, ValueError, RecursionError:
                print(f"{file}: cannot inspect source safely")
                failed = True
                continue
            for line in lines:
                print(f"{file}:{line}: prohibited legacy JOSE import")
                failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
