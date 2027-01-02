"""Watch one trusted process independently of runtime availability; hold no credentials."""

from __future__ import annotations

import json
import os
import selectors
import signal
import struct
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime

from mycelial.worker_limits import OUTPUT_BYTES


def main() -> int:
    """Relay bounded pipes, stopping the entire child group on EOF or original deadline."""
    script, expires = sys.argv[1:3]
    decision = sys.argv[3:]
    remaining = (datetime.fromisoformat(expires) - datetime.now(UTC)).total_seconds()
    if remaining <= 0:
        return 2
    deadline = time.monotonic() + remaining
    complete_deadline = deadline
    if decision:
        remaining = min(remaining, 5)
        deadline = min(deadline, time.monotonic() + remaining)
    process = subprocess.Popen(  # noqa: S603 - fixed interpreter, verified operator-installed script
        [
            sys.executable,
            "-I",
            "-B",
            "-m",
            "mycelial._worker_entrypoint",
            script,
            *(["--decision"] if decision else []),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={"PYTHONMALLOC": "malloc"},
        close_fds=True,
        start_new_session=True,
    )
    if process.stdin is None or process.stdout is None or process.stderr is None:
        raise RuntimeError("worker_pipes_unavailable")

    def stop_child() -> bool:
        # The supervisor owns the whole process group. Cooperative termination
        # gets at most five seconds, then forced stopping and exit inspection.
        try:
            os.killpg(process.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        try:
            process.wait(timeout=1)
        except subprocess.TimeoutExpired:
            return False
        return True

    def expire() -> None:
        # Independent of relay I/O: blocked input/output cannot defer stopping.
        os._exit(2 if stop_child() else 124)

    watchdog = threading.Timer(remaining, expire)
    watchdog.daemon = True
    try:
        watchdog.start()
    except RuntimeError:
        expire()

    def stop(*_: object) -> None:
        # A signal can interrupt the main thread while it holds the lock of `process`.
        # Waiting here would then never see the exit, so another thread stops the child.
        try:
            threading.Thread(target=expire, daemon=True).start()
        except RuntimeError:
            expire()

    signal.signal(signal.SIGTERM, stop)
    output = logs = 0
    startup = bytearray()
    ready = not decision
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(sys.stdin.buffer, selectors.EVENT_READ, "runtime")
            selector.register(process.stdout, selectors.EVENT_READ, "worker")
            selector.register(process.stderr, selectors.EVENT_READ, "log")
            while time.monotonic() < deadline:
                for key, _ in selector.select(min(0.1, max(0, deadline - time.monotonic()))):
                    data = os.read(key.fd, 65536)
                    if not data:
                        if key.data == "runtime":
                            return 2
                        selector.unregister(key.fileobj)
                        continue
                    if key.data == "worker":
                        output += len(data)
                        if output > OUTPUT_BYTES:
                            return 2
                        if not ready:
                            startup.extend(data)
                            if len(startup) >= 4:
                                length = struct.unpack("!I", startup[:4])[0]
                                if not 1 <= length <= 1048576:
                                    return 2
                                if len(startup) >= length + 4:
                                    frame = json.loads(startup[4 : 4 + length])
                                    if (
                                        frame.get("kind") != "ready"
                                        or frame.get("jobId") != decision[1]
                                        or frame.get("generation") != int(decision[2])
                                    ):
                                        return 2
                                    ready = True
                                    startup.clear()
                                    remaining = min(
                                        complete_deadline - time.monotonic(), float(decision[0])
                                    )
                                    deadline = time.monotonic() + remaining
                                    watchdog.cancel()
                                    watchdog = threading.Timer(remaining, expire)
                                    watchdog.daemon = True
                                    watchdog.start()
                        sys.stdout.buffer.write(data)
                        sys.stdout.buffer.flush()
                    elif key.data == "log":
                        logs += len(data)
                        if logs > 65536:
                            return 2
                    else:
                        process.stdin.write(data)
                        process.stdin.flush()
                if process.poll() is not None and len(selector.get_map()) == 1:
                    return int(process.returncode)
        return 2
    except OSError, ValueError, KeyError, TypeError:
        return 2
    finally:
        # Stopping is now in progress, and its result is the exit code. A late stop signal
        # must not replace that code: the runtime would read a proved stop as unknown.
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        watchdog.cancel()
        if not stop_child():
            os._exit(124)
        process.stdin.close()
        process.stdout.close()
        process.stderr.close()


if __name__ == "__main__":
    raise SystemExit(main())
