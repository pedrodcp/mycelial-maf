"""Capture actual exit status for each independently selected Linux component cohort."""

import json
import subprocess
from pathlib import Path

results = []
for cohort in ("corrected", "stops", "workers", "restricted"):
    command = ["bash", "/tmp/mycelial-cancellation-run-linux.sh", cohort]
    with Path(f"build/{cohort}-run.txt").open("w") as output:
        completed = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, check=False)
    results.append({"cohort": cohort, "command": command, "exitCode": completed.returncode})
    Path("build/regression-exit-codes.json").write_text(json.dumps(results, indent=2) + "\n")
    print(f"{cohort}: {completed.returncode}", flush=True)
raise SystemExit(int(any(result["exitCode"] for result in results)))
