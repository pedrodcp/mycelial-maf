"""Capture actual command exit codes for final local component qualification."""

import json
import os
import subprocess
import sys
from pathlib import Path

os.umask(0o027)
results = []
commands = [
    ("linux-quality", [".venv/bin/python", "tools/check.py"]),
    ("linux-build", [".venv/bin/python", "-m", "uv", "build", "--no-build-isolation"]),
    ("recovery", ["bash", "/tmp/mycelial18-run-linux.sh", "recovery"]),
    ("rootless-build", [".venv/bin/python", "-c", "import os; from pathlib import Path; from tools.restricted_image import prepare_image; prepare_image(Path('/run/user') / str(os.getuid()) / 'docker.sock')"]),
    ("recovery-rootless", ["bash", "/tmp/mycelial18-run-linux.sh", "recovery-rootless"]),
    ("workers", ["bash", "/tmp/mycelial18-run-linux.sh", "workers"]),
    ("scheduling", ["bash", "/tmp/mycelial18-run-linux.sh", "scheduling"]),
]
Path("build").mkdir(exist_ok=True)
for name, command in commands:
    environment = os.environ.copy()
    if name == "linux-quality":
        environment["PYTEST_ADDOPTS"] = "--tb=short --no-showlocals --junitxml=build/final-linux-quality.xml"
    with Path(f"build/final-{name}.log").open("w") as output:
        result = subprocess.run(command, env=environment, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"name": name, "command": command, "exitCode": result.returncode})
    Path("build/final-exit-codes.json").write_text(json.dumps(results, indent=2)+"\n")
    print(name, result.returncode, flush=True)
sys.exit(int(any(row["exitCode"] for row in results)))
