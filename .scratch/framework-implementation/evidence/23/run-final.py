"""Run bounded Linux component cohorts and retain every actual command status."""

import json
import os
import subprocess
from pathlib import Path

os.umask(0o027)
root = Path(".scratch/framework-implementation/evidence/23")
steps = [
    ("outcomes", ["bash", str(root / "run-linux.sh")]),
    ("work-final", ["bash", str(root / "run-work-final.sh")]),
    ("faults-final", ["bash", str(root / "run-faults-final.sh")]),
    ("regression", ["bash", str(root / "run-regression.sh")]),
    ("quality-build-manifest", [".venv/bin/python", str(root / "qualify-linux.py")]),
]
results = []
for name, command in steps:
    output_path = Path(f"build/23-final-{name}.log")
    with output_path.open("w") as output:
        result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"name": name, "command": command, "exitCode": result.returncode})
    Path("build/23-component-exit-codes.json").write_text(json.dumps(results, indent=2) + "\n")
    print(name, result.returncode, flush=True)
    if result.returncode:
        raise SystemExit(result.returncode)
