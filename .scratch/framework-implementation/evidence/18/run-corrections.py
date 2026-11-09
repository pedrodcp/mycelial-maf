"""Rerun checks affected by VM disk pressure and the explicit fixture file mode."""

import json
import os
import subprocess
import sys
from pathlib import Path

os.umask(0o027)
commands = [
    ("linux-quality-corrected", [".venv/bin/python", "tools/check.py"]),
    ("recovery-corrected", ["bash", "/tmp/mycelial18-run-linux.sh", "recovery"]),
]
results = []
for name, command in commands:
    environment = os.environ.copy()
    if name == "linux-quality-corrected":
        environment["PYTEST_ADDOPTS"] = "--tb=short --no-showlocals --junitxml=build/corrected-linux-quality.xml"
    with Path(f"build/{name}.log").open("w") as output:
        result = subprocess.run(command, env=environment, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"name": name, "command": command, "exitCode": result.returncode})
    Path("build/corrected-exit-codes.json").write_text(json.dumps(results, indent=2)+"\n")
    print(name, result.returncode, flush=True)
sys.exit(int(any(row["exitCode"] for row in results)))
