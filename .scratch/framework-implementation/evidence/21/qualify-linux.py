"""Retain exact local regression, quality and build commands and actual exit codes."""

import json
import os
import subprocess
import sys
from pathlib import Path

os.umask(0o027)
commands = [
    ("regression", ["bash", ".scratch/framework-implementation/evidence/21/run-linux.sh", "regression"]),
    ("linux-quality", [".venv/bin/python", "tools/check.py"]),
    ("linux-build", [".venv/bin/python", "-m", "uv", "build", "--no-build-isolation"]),
    ("linux-runtime-manifest", [".venv/bin/python", ".scratch/framework-implementation/evidence/19/runtime-manifest.py"]),
]
results = []
Path("build").mkdir(exist_ok=True)
for name, command in commands:
    environment = os.environ.copy()
    if name == "linux-quality":
        environment["PYTEST_ADDOPTS"] = "--tb=short --no-showlocals --junitxml=build/21-linux-quality.xml"
    with Path(f"build/21-{name}.log").open("w") as output:
        result = subprocess.run(command, env=environment, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"name": name, "command": command, "exitCode": result.returncode})
    Path("build/21-final-exit-codes.json").write_text(json.dumps(results, indent=2) + "\n")
    print(name, result.returncode, flush=True)
    if result.returncode:
        sys.exit(result.returncode)
