"""Installed synthetic hostile capability used only by the opt-in Linux harness."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import os
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path

from mycelial.worker_channel import JobChannel

# The worker runs Python in isolated mode, so a script cannot import its neighbour by name.
_location = importlib.util.spec_from_file_location("hostile_handler", "/hostile_handler.py")
if _location is None or _location.loader is None:
    raise RuntimeError("fixture_module_unavailable")
hostile_handler = importlib.util.module_from_spec(_location)
_location.loader.exec_module(hostile_handler)


def main() -> None:
    """Exercise observable denial/stream behavior inside a fresh restricted worker."""
    channel = JobChannel.connect()
    mode = channel.input.get("mode", "plain_echo")
    if "criteria" in channel.input and "result" in channel.input:
        # Synthetic exact-value check for the requester-validation component seam.
        channel.result(
            {
                "state": "passed"
                if channel.input["result"] == channel.input["criteria"].get("expected")
                else "failed",
                "reasonCode": "fixture_checked",
            }
        )
    elif mode == "plain_echo" and "artifactRef" in channel.input:
        with channel.artifact(channel.input["artifactRef"]) as stream:
            content = stream.read()
        channel.result({"sha256": hashlib.sha256(content).hexdigest(), "size": len(content)})
    elif mode == "staged_input":
        channel.result(hostile_handler.staged_input(channel, channel.input["artifactRefs"]))
    elif mode == "plain_echo":
        channel.result(channel.input)
    elif mode == "checkpoint":
        channel.result(
            {"input": channel.input, "checkpoint": channel.checkpoint, "resuming": channel.resuming}
        )
    elif mode == "echo":
        channel.result(channel.input["value"])
    elif mode == "slow":
        time.sleep(60)
    elif mode == "action":
        channel.result(channel.action({"operation": "reviewed"}))
    elif mode == "hostile":
        network = False
        try:
            with socket.create_connection(("192.0.2.1", 80), timeout=0.2):
                network = True
        except OSError:
            pass
        readonly = False
        try:
            Path("/input/unauthorised").write_text("x")
        except OSError:
            readonly = True
        script = Path.cwd() / "executable"
        script.write_text("#!/bin/sh\nexit 0\n")
        script.chmod(0o700)
        noexec = False
        try:
            subprocess.run([str(script)], check=False, timeout=1)  # noqa: S603 - test noexec mount
        except PermissionError:
            noexec = True
        channel.result(
            {
                "uid": os.getuid(),
                "host": Path(channel.input["host_path"]).exists(),
                "network": network,
                "socket": Path("/var/run/docker.sock").exists(),
                "readonly": readonly,
                "noexec": noexec,
                "secret": os.environ.get("MYCELIAL_TEST_SECRET"),
                "credential": Path(channel.input["credential_path"]).exists(),
                "other_job": (Path("/input") / channel.input["other_artifact"]).exists()
                or Path(channel.input["other_host_path"]).exists(),
            }
        )
    elif mode == "attack":
        channel.result(hostile_handler.ATTACKS[channel.input["attack"]]())
    elif mode == "surroundings":
        channel.result(hostile_handler.surroundings(channel.input))
    elif mode == "exhaust_everything":
        hostile_handler.everything()
    elif mode == "exhaust_own_memory":
        blocks = []
        while True:
            blocks.append(bytearray(b"x" * 4194304))
    elif mode == "partial_frame":
        # Promise the largest frame, send almost nothing, and keep the stream open.
        sys.stdout.buffer.write(struct.pack("!I", 1048576) + b"{")
        sys.stdout.buffer.flush()
        time.sleep(60)
    elif mode == "launch_frame":
        frame = json.loads(channel.stream.encode("action_request", {})[4:])
        frame.update(kind="launch", payload={"image": "attacker", "command": ["sh"]})
        content = json.dumps(frame).encode()
        sys.stdout.buffer.write(struct.pack("!I", len(content)) + content)
        sys.stdout.buffer.flush()
        time.sleep(60)
    elif mode == "duplicate_key_frame":
        content = channel.stream.encode("result", {"mode": "inline", "value": {}})[4:]
        content = b'{"kind":"action_request",' + content[1:]
        sys.stdout.buffer.write(struct.pack("!I", len(content)) + content)
        sys.stdout.buffer.flush()
        time.sleep(60)
    elif mode in {"wrong_generation", "wrong_job", "replayed_sequence"}:
        if mode == "wrong_generation":
            channel.stream.generation += 1
        elif mode == "wrong_job":
            channel.stream.job = "00000000-0000-4000-8000-000000000999"
        else:
            channel.stream.sent = 1
        channel.result({})
    elif mode == "oversized_frame":
        sys.stdout.buffer.write(struct.pack("!I", 1048577))
        sys.stdout.buffer.flush()
    elif mode == "stderr_flood":
        sys.stderr.buffer.write(b"x" * 131072)
        sys.stderr.buffer.flush()
        channel.result({})
    elif mode == "output_flood":
        (Path.cwd() / "huge").write_bytes(b"x" * 16777217)
        channel.result({})
    elif mode == "symlink":
        identifier = "00000000-0000-4000-8000-000000000999"
        (Path.cwd() / identifier).symlink_to("/etc/passwd")
        sys.stdout.buffer.write(
            channel.stream.encode(
                "result",
                {
                    "mode": "staged",
                    "artifactId": identifier,
                    "sha256": "0" * 64,
                },
            )
        )
        sys.stdout.buffer.flush()
        time.sleep(10)
    elif mode == "action_then_invalid":
        sys.stdout.buffer.write(
            channel.stream.encode("action_request", {"operation": "reviewed"})
            + channel.stream.encode("result", {"mode": "inline", "value": {}})
        )
        sys.stdout.buffer.flush()
        time.sleep(10)


if __name__ == "__main__":
    main()
