"""Retain exact final local component commands and their actual exit codes."""

import json
import os
import subprocess
import sys
from pathlib import Path

os.umask(0o027)
commands = [
    ("service-build", [".venv/bin/python", "-c", "from tools.service_image import prepare_image; prepare_image(image='mycelial-decisions-compat:local')"]),
    ("restricted-build", [".venv/bin/python", "-m", "tools.restricted_image"]),
    ("decisions", ["bash", ".scratch/framework-implementation/evidence/20/run-linux.sh", "decisions"]),
    ("restricted", ["bash", ".scratch/framework-implementation/evidence/20/run-linux.sh", "restricted"]),
    ("policy", ["bash", ".scratch/framework-implementation/evidence/20/run-linux.sh", "policy"]),
    ("workers", ["bash", ".scratch/framework-implementation/evidence/20/run-linux.sh", "workers"]),
    ("linux-quality", [".venv/bin/python", "tools/check.py"]),
    ("linux-build", [".venv/bin/python", "-m", "uv", "build", "--no-build-isolation"]),
    ("linux-runtime-manifest", [".venv/bin/python", ".scratch/framework-implementation/evidence/19/runtime-manifest.py"]),
]
results = []
Path("build").mkdir(exist_ok=True)
for name, command in commands:
    environment = os.environ.copy()
    environment["MYCELIAL_ROOTLESS_SOCKET"] = f"/run/user/{os.getuid()}/docker.sock"
    if name == "linux-quality":
        environment["PYTEST_ADDOPTS"] = "--tb=short --no-showlocals --junitxml=build/20-linux-quality.xml"
    with Path(f"build/20-{name}.log").open("w") as output:
        result = subprocess.run(command, env=environment, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"name": name, "command": command, "exitCode": result.returncode})
    Path("build/20-final-exit-codes.json").write_text(json.dumps(results, indent=2) + "\n")
    print(name, result.returncode, flush=True)
    if result.returncode:
        sys.exit(result.returncode)
