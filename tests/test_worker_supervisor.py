"""A stop signal near the deadline must not hide the proof that the worker stopped."""

from __future__ import annotations

import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path


def test_a_stop_signal_at_the_deadline_keeps_the_proved_stop(tmp_path: Path) -> None:
    script = tmp_path / "worker.py"
    script.write_text("import time\ntime.sleep(60)\n")

    def stop(offset: float) -> int:
        deadline = time.monotonic() + 2
        expires = datetime.now(UTC) + timedelta(seconds=2)
        with subprocess.Popen(  # noqa: S603 - fixed interpreter and test script
            [
                sys.executable,
                "-I",
                "-B",
                "-m",
                "mycelial._worker_supervisor",
                str(script),
                expires.isoformat(),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
        ) as process:
            time.sleep(max(0, deadline + offset - time.monotonic()))
            process.terminate()
            return process.wait(timeout=20)

    offsets = [step / 1000 for step in range(-4, 20)]
    with ThreadPoolExecutor(max_workers=4) as pool:
        codes = list(pool.map(stop, offsets))
    # The runtime reads a signal or 124 as an unknown stop, and then keeps the place forever.
    assert all(code >= 0 and code != 124 for code in codes), codes
