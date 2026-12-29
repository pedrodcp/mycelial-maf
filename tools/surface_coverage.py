"""Record which SDK methods and which installed commands the real-service tests use.

The recorder watches the public methods of the SDK clients in the test process, and each
``mycelial`` command that a test starts as a process. It keeps only the name of the method
or command and the result kind: no argument, address, identifier or output.

``python -m tools.surface_coverage build/surface-*.json`` merges the records of all groups.
It fails when a method or a command has no accepted use. A use without a refusal is shown,
because some reads have no state that a caller can be refused for.
"""

from __future__ import annotations

import argparse
import functools
import importlib
import inspect
import json
import pkgutil
import subprocess
import sys
import threading
from collections.abc import Callable, Iterable, Sequence
from itertools import pairwise
from pathlib import Path, PurePath
from typing import Any
from unittest.mock import patch

import mycelial.cli
import mycelial.services

# kind ("sdk" or "cli"), name, result ("accepted" or "refused")
Use = tuple[str, str, str]


def sdk_methods() -> dict[str, tuple[type, str]]:
    """Return each public method of each SDK client class, by its readable name."""
    found = {}
    for module in pkgutil.iter_modules(mycelial.services.__path__):
        if module.name != "client" and not module.name.endswith("_client"):
            continue
        source = importlib.import_module(f"mycelial.services.{module.name}")
        for name, kind in inspect.getmembers(source, inspect.isclass):
            if kind.__module__ != source.__name__ or not name.endswith("Client"):
                continue
            for method, value in vars(kind).items():
                if inspect.isfunction(value) and method[0] != "_" and method != "close":
                    found[f"{name}.{method}"] = (kind, method)
    return dict(sorted(found.items()))


class _Parser(Exception):
    """Carry the complete parser out of the command's entry point."""


def _parser() -> argparse.ArgumentParser:
    def stop(self: argparse.ArgumentParser, *_: Any, **__: Any) -> None:
        raise _Parser(self)

    with patch.object(argparse.ArgumentParser, "parse_args", stop):
        try:
            mycelial.cli.main()
        except _Parser as found:
            parser: argparse.ArgumentParser = found.args[0]
            return parser
    raise RuntimeError("command_parser_not_found")


def commands() -> dict[str, argparse.ArgumentParser]:
    """Return each installed command that does one operation, such as ``goal show``."""
    found = {}

    def walk(parser: argparse.ArgumentParser, words: tuple[str, ...]) -> None:
        children = [
            action for action in parser._actions if isinstance(action, argparse._SubParsersAction)
        ]
        if not children:
            found[" ".join(words)] = parser
        for action in children:
            for word, child in action.choices.items():
                walk(child, (*words, word))

    walk(_parser(), ())
    return dict(sorted(found.items()))


def command_name(arguments: object, names: Iterable[str]) -> str | None:
    """Return the ``mycelial`` command in a process call, or None for another program."""
    if not isinstance(arguments, Sequence) or isinstance(arguments, str | bytes):
        return None
    words = [str(word) for word in arguments]
    for index, word in enumerate(words):
        if PurePath(word).name == "mycelial" or word == "mycelial.cli":
            rest = words[index + 1 :]
            break
    else:
        # A service container starts the same program without its name.
        return "serve" if ("serve", "--config") in pairwise(words) else None
    return next((name for name in names if rest[: len(name.split())] == name.split()), None)


class SurfaceRecorder:
    """Collect the used methods and commands for the time of one test session."""

    def __init__(self) -> None:
        """Read the public surface; nothing is watched before ``start``."""
        self.uses: set[Use] = set()
        self._methods = sdk_methods()
        self._commands = list(commands())
        self._lock = threading.Lock()
        self._originals: list[tuple[type, str, Callable[..., Any]]] = []
        self._run = subprocess.run

    def _add(self, kind: str, name: str, *, accepted: bool) -> None:
        with self._lock:
            self.uses.add((kind, name, "accepted" if accepted else "refused"))

    def _watch(self, name: str, original: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(original)
        def method(*args: Any, **kwargs: Any) -> Any:
            try:
                value = original(*args, **kwargs)
            except Exception:
                self._add("sdk", name, accepted=False)
                raise
            self._add("sdk", name, accepted=True)
            return value

        return method

    def start(self) -> None:
        """Watch without changing an argument, a result or an error."""
        for name, (kind, method) in self._methods.items():
            original = vars(kind)[method]
            self._originals.append((kind, method, original))
            setattr(kind, method, self._watch(name, original))

        @functools.wraps(self._run)
        def run(*args: Any, **kwargs: Any) -> Any:
            name = command_name(args[0] if args else kwargs.get("args"), self._commands)
            try:
                result = self._run(*args, **kwargs)
            except subprocess.CalledProcessError:
                if name is not None:
                    self._add("cli", name, accepted=False)
                raise
            if name is not None:
                self._add("cli", name, accepted=result.returncode == 0)
            return result

        subprocess.run = run

    def stop(self) -> None:
        """Give the classes and the library their own functions back."""
        for kind, method, original in self._originals:
            setattr(kind, method, original)
        self._originals.clear()
        subprocess.run = self._run


def report(uses: Iterable[Use]) -> tuple[list[str], list[str]]:
    """Return one line for each method and command, and the names without accepted use."""
    seen = set(uses)
    lines, gaps = [], []
    for kind, names in (("sdk", list(sdk_methods())), ("cli", list(commands()))):
        for name in names:
            results = [value for value in ("accepted", "refused") if (kind, name, value) in seen]
            lines.append(f"{kind} {name}: {', '.join(results) or 'not used'}")
            if "accepted" not in results:
                gaps.append(f"{kind} {name}")
    return lines, gaps


def main(arguments: list[str]) -> int:
    """Merge the given records and fail when a method or command has no accepted use."""
    uses = {
        (str(kind), str(name), str(result))
        for path in arguments
        for kind, name, result in json.loads(Path(path).read_text())
    }
    lines, gaps = report(uses)
    print("\n".join(lines))
    print(f"{len(lines) - len(gaps)} of {len(lines)} methods and commands have an accepted use")
    return 1 if gaps else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
