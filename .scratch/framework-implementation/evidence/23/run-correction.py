"""Run bounded Linux component cohorts and retain every actual command status."""

import json
import os
import subprocess
from pathlib import Path

os.umask(0o027)
root = Path(".scratch/framework-implementation/evidence/23")
steps = [
    ("regression-tail", ["bash", str(root / "run-regression-tail.sh")]),
    ("closed-request", ["bash", str(root / "run-closed-request.sh")]),
    ("quality-build-manifest", [".venv/bin/python", str(root / "qualify-linux.py")]),
]
results = []
for name, command in steps:
    output_path = Path(f"build/23-final-{name}.log")
    with output_path.open("w") as output:
        result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"name": name, "command": command, "exitCode": result.returncode})
    Path("build/23-correction-exit-codes.json").write_text(json.dumps(results, indent=2) + "\n")
    print(name, result.returncode, flush=True)
raise SystemExit(1 if any(item["exitCode"] for item in results) else 0)
