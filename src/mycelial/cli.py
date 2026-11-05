"""Expose installed build identity without enabling deferred runtime commands."""

from __future__ import annotations

import argparse
from importlib.metadata import version


def main() -> int:
    """Run the management CLI's build-information surface."""
    parser = argparse.ArgumentParser(prog="mycelial", description="Mycelial management CLI")
    parser.add_argument(
        "--version", action="version", version=f"mycelial {version('mycelial-maf')}"
    )
    parser.parse_args()
    parser.print_help()
    return 0
