"""Retain actual commands, outputs and exit codes for Linux component qualification."""

import json
import os
import subprocess
import sys
from pathlib import Path

os.umask(0o027)
commands = [
    ("linux-quality", [".venv/bin/python", "tools/check.py"]),
    ("linux-build", [".venv/bin/python", "-m", "uv", "build", "--no-build-isolation"]),
    ("goal-regressions", ["bash", "/tmp/mycelial19-run-linux.sh", "goal-regressions"]),
    ("cancellation", ["bash", "/tmp/mycelial19-run-linux.sh", "corrected"]),
    ("workers", ["bash", "/tmp/mycelial19-run-linux.sh", "workers"]),
    ("scheduling", ["bash", "/tmp/mycelial19-run-linux.sh", "scheduling"]),
    ("work", ["bash", "/tmp/mycelial19-run-linux.sh", "work"]),
    ("rootless-build", [".venv/bin/python", "-c", "import os; from pathlib import Path; from tools.restricted_image import prepare_image; prepare_image(Path('/run/user') / str(os.getuid()) / 'docker.sock')"]),
    ("stops", ["bash", "/tmp/mycelial19-run-linux.sh", "stops"]),
    ("linux-runtime-manifest", [".venv/bin/python", ".scratch/framework-implementation/evidence/19/runtime-manifest.py"]),
]
results = []
Path("build").mkdir(exist_ok=True)
for name, command in commands:
    environment = os.environ.copy()
    if name == "linux-quality":
        environment["PYTEST_ADDOPTS"] = "--tb=short --no-showlocals --junitxml=build/19-linux-quality.xml"
    with Path(f"build/19-{name}.log").open("w") as output:
        result = subprocess.run(command, env=environment, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"name": name, "command": command, "exitCode": result.returncode})
    Path("build/19-regression-exit-codes.json").write_text(json.dumps(results, indent=2) + "\n")
    print(name, result.returncode, flush=True)
sys.exit(int(any(row["exitCode"] for row in results)))
