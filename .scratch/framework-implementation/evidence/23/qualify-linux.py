"""Retain exact Linux quality/build commands and actual exit statuses."""

import json
import os
import subprocess
from pathlib import Path

os.umask(0o027)
commands = [
    ("quality", [".venv/bin/python", "tools/check.py"]),
    ("build", [".venv/bin/python", "-m", "uv", "build", "--no-build-isolation"]),
    ("manifest", [".venv/bin/python", ".scratch/framework-implementation/evidence/19/runtime-manifest.py"]),
]
results = []
Path("build").mkdir(exist_ok=True)
for name, command in commands:
    environment = os.environ.copy()
    if name == "quality":
        environment["PYTEST_ADDOPTS"] = "--tb=short --no-showlocals --junitxml=build/23-linux-quality.xml"
    with Path(f"build/23-linux-{name}.log").open("w") as output:
        result = subprocess.run(command, env=environment, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"name": name, "command": command, "exitCode": result.returncode})
    Path("build/23-final-exit-codes.json").write_text(json.dumps(results, indent=2) + "\n")
    print(name, result.returncode, flush=True)
    if result.returncode:
        raise SystemExit(result.returncode)
