"""Run the fifty-agent load test and write its raw records and its report.

``python -m tests.integration.load_run --profile reference --runs 3 --output DIR``

Each run gets new issuers, databases and agents, so the runs are independent. The
guide is ``docs/toolchain/load-test.md``. The command ends with 1 when a run fails.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import Engine, text

from tests.integration.load_topology import LoadAgent, LoadTopology
from tools.identity_fixture import ROOT, write_private
from tools.load_profile import (
    PROFILES,
    LoadProfile,
    burst_starts,
    event_schedule,
    goal_offsets,
)
from tools.load_report import RunRecords, Task, evaluate
from tools.network_fixture import NETWORK_ID

SAMPLE_SECONDS = 3
# The controllers finish their last goals in this time after the measured window.
SETTLE_SECONDS = 90
# The separate status burst starts this time after the measured window.
STATUS_PAUSE_SECONDS = 10
# A start of all controllers takes longer on a small computer.
READY_SECONDS = 300


class Samples:
    """Read the host, the agent processes and the queues while a run is active."""

    def __init__(self, topology: LoadTopology, output: Path) -> None:
        """Find the main process of each agent service."""
        self.topology = topology
        self.stream = output.open("x", encoding="utf-8")
        self.processes = {
            agent.name: int(
                agent.owner.fixture.docker("inspect", "--format", "{{.State.Pid}}", agent.container)
            )
            for agent in topology.agents
        }
        self.rows: list[dict[str, Any]] = []
        self.failures = 0
        self._stop = threading.Event()
        self._processor = processor_times()
        self._asked = datetime.now(UTC)
        self._thread = threading.Thread(target=self._run, daemon=True)
        self.start_counters = host_counters()

    def start(self) -> None:
        """Begin the regular samples."""
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.wait(SAMPLE_SECONDS):
            try:
                row = self._sample()
            except Exception as error:
                self.failures += 1
                row = {"at": time.time(), "failure": type(error).__name__}
            self.rows.append(row)
            self.stream.write(json.dumps(row, separators=(",", ":")) + "\n")
            self.stream.flush()

    def _sample(self) -> dict[str, Any]:
        busy, total = processor_times()
        before = self._processor
        self._processor = (busy, total)
        queues = [queue_counts(agent.operator) for agent in self.topology.agents]
        assert self.topology.network_operator is not None
        now = datetime.now(UTC)
        with self.topology.network_operator.begin() as connection:
            requests = connection.execute(
                text(
                    "SELECT count(*) FROM control.proof_replay "
                    "WHERE seen_at>=:start AND seen_at<:end"
                ),
                {"start": self._asked, "end": now},
            ).scalar_one()
        self._asked = now
        return {
            "at": time.time(),
            "processor": (busy - before[0]) / max(1, total - before[1]),
            "memory": memory_share(),
            "rss": {name: resident_bytes(pid) for name, pid in self.processes.items()},
            "backlog": sum(queue["inbox"] + queue["outbox"] for queue in queues),
            "active": sum(sum(queue.values()) for queue in queues),
            "membershipRequests": requests,
        }

    def close(self) -> None:
        """End the samples."""
        self._stop.set()
        if self._thread.ident is not None:
            self._thread.join(timeout=60)
        self.stream.close()


def processor_times() -> tuple[int, int]:
    """Return the busy and the total time of all processors."""
    values = [int(value) for value in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]
    idle = values[3] + values[4]
    return sum(values) - idle, sum(values)


def memory_share() -> float:
    """Return the share of the memory that is not available for new work."""
    values = {
        line.split(":")[0]: int(line.split()[1])
        for line in Path("/proc/meminfo").read_text().splitlines()
    }
    return 1 - values["MemAvailable"] / values["MemTotal"]


def host_counters() -> dict[str, int]:
    """Return the counters that must not increase: swapped pages, and kills for memory."""
    values = dict(line.split() for line in Path("/proc/vmstat").read_text().splitlines())
    return {
        "swapped": int(values["pswpin"]) + int(values["pswpout"]),
        "killed": int(values.get("oom_kill", 0)),
    }


def resident_bytes(process: int) -> int:
    """Return the resident memory of one process. A dead process is a failure."""
    for line in Path(f"/proc/{process}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    raise RuntimeError("agent_process_missing")


def queue_counts(engine: Engine) -> dict[str, int]:
    """Count the work of one agent that is not complete."""
    with engine.begin() as connection:
        row = (
            connection.execute(
                text(
                    "SELECT "
                    "(SELECT count(*) FROM control.inbox WHERE state='pending') inbox,"
                    "(SELECT count(*) FROM control.outbox WHERE state<>'recorded') outbox,"
                    "(SELECT count(*) FROM control.work_tasks WHERE record->>'lifecycle'='open') "
                    "tasks,"
                    "(SELECT count(*) FROM control.goal_evaluations WHERE state<>'done') "
                    "evaluations,"
                    "(SELECT count(*) FROM control.goals WHERE record->>'lifecycle' "
                    "IN ('active','blocked','suspended')) goals"
                )
            )
            .mappings()
            .one()
        )
        return {key: int(value) for key, value in row.items()}


def write_specs(topology: LoadTopology, directory: Path, profile: LoadProfile) -> list[Path]:
    """Write one private file per process: who it is, and what it does at which time."""
    common = {
        "run": directory.name,
        "start": str(directory / "start"),
        "stop": str(directory / "stop"),
    }
    offsets = iter(goal_offsets(profile))
    agents = [
        {
            "name": agent.name,
            "settings": agent.settings.model_dump(mode="json"),
            "ownerPrincipal": str(agent.owner.manager_principal),
            "eventPrincipal": str(agent.owner.publisher_principal),
            "catalog": agent.definitions["catalog"],
            "goalTypes": {
                kind: agent.definitions[kind]
                for kind in ("standing", "finite")
                if kind in agent.definitions
            },
            "finite": agent.finite,
            "goalOffset": next(offsets) if agent.finite else 0,
            "goalPeriod": profile.goal_period_seconds,
            "goalSeconds": 1200,
            "offset": index / profile.monitors,
            "lifetimeSeconds": profile.warm_up_seconds + profile.measure_seconds + 3600,
        }
        for index, agent in enumerate(topology.monitors)
    ]
    specs: list[dict[str, Any]] = [
        {
            "role": "agent",
            "agent": agent,
            "pollSeconds": profile.membership_poll_seconds,
        }
        for agent in agents
    ]
    publishers = []
    for owner in topology.owners:
        files = {}
        for name, key in (
            ("assertion", owner.publisher.assertion_key),
            ("proof", owner.publisher.proof_key),
        ):
            path = directory / f"publisher-{owner.index}-{name}.json"
            write_private(path, json.dumps(key.as_dict(private=True)))
            files[f"{name}_key_file"] = str(path)
        publishers.append(
            {
                "client_id": owner.publisher.client_id,
                "token_endpoint": owner.publisher.endpoint,
                **files,
            }
        )
    authorities = str(topology.authorities)
    specs.append(
        {
            "role": "events",
            "authorities": authorities,
            "publishers": publishers,
            "receivers": [
                {
                    "origin": agent.settings.public_origin,
                    "agent": agent.identifier,
                    "publisher": agent.owner.index,
                }
                for agent in topology.monitors
            ],
            "events": event_schedule(profile),
        }
    )
    assert topology.network_settings is not None
    specs.append(
        {
            "role": "status",
            "authorities": authorities,
            "network": topology.network_settings.public_origin,
            "networkId": NETWORK_ID,
            "members": [
                {"profile": agent.settings.network_agent_profile, "agent": agent.identifier}
                for agent in topology.agents
            ],
            "perSecond": profile.status_burst_per_second,
            "seconds": profile.status_burst_seconds,
            "pause": STATUS_PAUSE_SECONDS,
        }
    )
    paths = []
    for index, spec in enumerate(specs):
        path = directory / f"{index:02}-{spec['role']}.json"
        record = path.with_suffix(".records")
        write_private(path, json.dumps({**common, "record": str(record), **spec}))
        paths.append(path)
    return paths


def read_records(paths: list[Path]) -> dict[str, list[dict[str, Any]]]:
    """Return the records of all processes by kind."""
    found: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for path in paths:
        record = path.with_suffix(".records")
        if record.exists():
            for line in record.read_text().splitlines():
                value = json.loads(line)
                found[value["kind"]].append(value)
    return found


def seconds(value: Any) -> float | None:
    """Read one stored time of a service."""
    return datetime.fromisoformat(value).timestamp() if value else None


def collect_tasks(
    topology: LoadTopology, found: dict[str, list[dict[str, Any]]], begin: float, end: float
) -> list[Task]:
    """Join both sides of each work request that was sent in the measured window."""
    released: dict[str, float] = {}
    for send in found["released"]:
        released.setdefault(send["request"], send["at"])
    decisions: dict[str, tuple[LoadAgent, dict[str, Any]]] = {}
    for provider in topology.providers:
        with provider.operator.begin() as connection:
            rows = connection.execute(
                text(
                    "SELECT q.request_id,q.decision,t.record task,j.job "
                    "FROM control.work_requests q "
                    "LEFT JOIN control.work_tasks t ON t.task_id=q.task_id "
                    "LEFT JOIN control.worker_jobs j ON j.task_id=q.task_id"
                )
            ).mappings()
            for row in rows:
                decisions[str(row["request_id"])] = (provider, dict(row))
    tasks = []
    for requester in topology.monitors:
        if not requester.finite:
            continue
        with requester.operator.begin() as connection:
            attempts = connection.execute(
                text("SELECT request_id,provider_id,record FROM control.work_attempts")
            ).mappings()
            for attempt in attempts:
                sent = seconds(attempt["record"].get("dispatchedAt"))
                if sent is None or not begin <= sent < end:
                    continue
                joined = decisions.get(str(attempt["request_id"]))
                if joined is None:
                    tasks.append(Task(str(attempt["provider_id"]), sent, "none"))
                    continue
                provider, answer = joined
                decision, task, job = answer["decision"], answer["task"], answer["job"]
                state = decision["decision"]
                tasks.append(
                    Task(
                        provider.name,
                        sent,
                        state,
                        None if state == "pending" else seconds(decision.get("decidedAt")),
                        seconds(job["createdAt"]) if job else None,
                        seconds(job["updatedAt"])
                        if job and job["state"] in {"stopped", "completed", "failed"}
                        else None,
                        seconds(task["acceptedTerms"]["completeBy"]) if task else None,
                        task["lifecycle"] if task else None,
                        released.get(str(attempt["request_id"])),
                    )
                )
    return tasks


def collect_reassessments(
    topology: LoadTopology, found: dict[str, list[dict[str, Any]]], begin: float, end: float
) -> list[tuple[float, float | None]]:
    """Join each durable event with the time of its recorded evaluation."""
    done = {row["evaluation"]: row["at"] for row in found["evaluated"]}
    values = []
    for agent in topology.monitors:
        with agent.operator.begin() as connection:
            rows = connection.execute(
                text(
                    "SELECT i.receipt,e.evaluation_id FROM control.inbox i "
                    "LEFT JOIN control.goal_events e USING(receipt_id) WHERE i.channel='event'"
                )
            ).all()
        for receipt, evaluation in rows:
            at = seconds(receipt["receivedAt"])
            if at is not None and begin <= at < end:
                values.append((at, done.get(str(evaluation))))
    return values


def forbidden_results(
    topology: LoadTopology, found: dict[str, list[dict[str, Any]]]
) -> dict[str, int | None]:
    """Count the results that must never occur, with the operator's own database view."""
    limits = topology.profile.limits()
    counts: Counter[str] = Counter()
    accepted: dict[str, set[str]] = defaultdict(set)
    operations: Counter[str] = Counter()
    for provider in topology.providers:
        with provider.operator.begin() as connection:
            accepted[provider.identifier] = {
                str(value)
                for value in connection.execute(
                    text("SELECT task_id FROM control.work_tasks")
                ).scalars()
            }
            operations.update(
                connection.execute(
                    text(
                        "SELECT terms->>'operationId' FROM control.work_requests "
                        "WHERE task_id IS NOT NULL"
                    )
                ).scalars()
            )
            counts["repeated executions"] += connection.execute(
                text("SELECT count(*) FROM control.worker_jobs WHERE (job->>'generation')::int>1")
            ).scalar_one()
    counts["repeated executions"] += sum(value - 1 for value in operations.values())
    providers = [UUID(agent.identifier) for agent in topology.providers]
    received = defaultdict(set)
    for index, agent in enumerate(topology.monitors):
        with agent.operator.begin() as connection:
            received[index] = set(
                connection.execute(
                    text("SELECT external_id FROM control.inbox WHERE channel='event'")
                ).scalars()
            )
            for reference in connection.execute(
                text("SELECT record->'taskRef' FROM control.work_searches WHERE record ? 'taskRef'")
            ).scalars():
                if reference["taskId"] not in accepted[reference["agentId"]]:
                    counts["accepted tasks lost"] += 1
            counts["goals over their budget"] += connection.execute(
                text(
                    "SELECT count(*) FROM control.goals WHERE "
                    "(record->'workBudget'->>'requestsUsed')::int>:requests OR "
                    "(record->'workBudget'->>'revisionsUsed')::int>:revisions"
                ),
                {"requests": limits["goalRequestUnits"], "revisions": limits["goalRevisionUnits"]},
            ).scalar_one()
            counts["monitoring goals that spent work"] += connection.execute(
                text(
                    "SELECT count(*) FROM control.goals WHERE record->>'kind'='standing' AND "
                    "((record->'workBudget'->>'requestsUsed')::int>0 OR "
                    "(record->'workBudget'->>'revisionsUsed')::int>0)"
                )
            ).scalar_one()
            counts["forbidden disclosures"] += connection.execute(
                text(
                    "SELECT count(*) FROM control.disclosure_decisions "
                    "WHERE claimed_at IS NOT NULL "
                    "AND (state='denied' OR claimed_at>=expires_at "
                    "OR NOT recipient_id=ANY(:providers))"
                ),
                {"providers": providers},
            ).scalar_one()
    counts["acknowledged events lost"] = sum(
        row["event"] not in received[row["receiver"]]
        for row in found["event"]
        if row["outcome"] == "ok"
    )
    counts["wrong results"] = len(found["wrong_result"])
    counts["controller crashes"] = len(found["crash"])
    names = (
        "accepted tasks lost",
        "acknowledged events lost",
        "controller crashes",
        "forbidden disclosures",
        "goals over their budget",
        "monitoring goals that spent work",
        "repeated executions",
        "wrong results",
    )
    return {name: counts[name] for name in names}


def build_records(
    topology: LoadTopology,
    profile: LoadProfile,
    samples: Samples,
    found: dict[str, list[dict[str, Any]]],
    begin: float,
) -> RunRecords:
    """Keep only the measured window of the raw records."""
    start = begin + profile.warm_up_seconds
    end = start + profile.measure_seconds

    def window(kind: str, key: str = "at") -> list[dict[str, Any]]:
        return [row for row in found[kind] if start <= row[key] < end]

    def timed(rows: list[dict[str, Any]]) -> list[tuple[float, float, str]]:
        return [(row["sent"], row["seconds"], row["outcome"]) for row in rows]

    rows = [row for row in samples.rows if "failure" not in row]
    measured = [row for row in rows if start <= row["at"] < end]
    memory: dict[str, list[tuple[float, int]]] = defaultdict(list)
    for row in measured:
        for name, size in row["rss"].items():
            memory[name].append((row["at"], size))
    counters = host_counters()
    return RunRecords(
        begin=start,
        end=end,
        events=timed(window("event", "sent")),
        membership=timed(window("membership", "sent")),
        status_burst=timed(found["status_burst"]),
        reassessments=collect_reassessments(topology, found, start, end),
        tasks=collect_tasks(topology, found, start, end),
        request_seconds=[row["seconds"] for row in window("accepted")],
        goals=Counter(row["outcome"] for row in window("goal", "started")),
        errors=Counter(row["code"] for row in window("error")),
        calls=sum(row["count"] for row in window("calls")),
        membership_requests=sum(row["membershipRequests"] for row in measured),
        # The burst can end after the window, so keep the later samples too.
        backlog=[(row["at"], row["backlog"]) for row in rows],
        bursts=[begin + offset for offset in burst_starts(profile)],
        host=[(row["at"], row["processor"], row["memory"]) for row in measured],
        swapped_pages=counters["swapped"] - samples.start_counters["swapped"],
        rss=dict(memory),
        killed=["host"] * (counters["killed"] - samples.start_counters["killed"])
        + [
            agent.name
            for agent in topology.agents
            if agent.owner.fixture.docker(
                "inspect", "--format", "{{.State.OOMKilled}} {{.State.Running}}", agent.container
            )
            != "false true"
        ],
        forbidden=forbidden_results(topology, found),
        active_objects=[(row["at"], row["active"]) for row in measured],
    )


def host_manifest(topology: LoadTopology, profile: LoadProfile) -> dict[str, Any]:
    """Record the actual computer, images and settings. Do not record names or addresses."""

    def output(*command: str) -> str:
        done = subprocess.run(  # noqa: S603 - fixed commands of the operator
            command, capture_output=True, text=True, check=False, cwd=ROOT
        )
        return done.stdout.strip()

    fixture = topology.owners[0].fixture
    information = Path("/proc/cpuinfo").read_text().splitlines()
    release = dict(
        line.split("=", 1)
        for line in Path("/etc/os-release").read_text().splitlines()
        if "=" in line
    )
    with fixture.connect() as connection:
        database = {
            name: str(connection.execute(f"SHOW {name}").fetchone()[0])  # type: ignore[index]
            for name in (
                "server_version",
                "max_connections",
                "shared_buffers",
                "fsync",
                "synchronous_commit",
            )
        }
    return {
        "profile": profile.record(),
        "limits": profile.limits(),
        "source": output("git", "rev-parse", "HEAD"),
        "changedFiles": bool(output("git", "status", "--porcelain")),
        "processors": os.cpu_count(),
        "processorModel": next(
            (line.split(":", 1)[1].strip() for line in information if "model name" in line), None
        ),
        "memoryBytes": os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE"),
        "storage": output("lsblk", "--nodeps", "--noheadings", "--output", "TYPE,SIZE,MODEL"),
        "kernel": platform.release(),
        "machine": platform.machine(),
        "system": release.get("PRETTY_NAME", "").strip('"'),
        "python": platform.python_version(),
        "container": json.loads(
            fixture.docker(
                "info",
                "--format",
                '{"version":{{json .ServerVersion}},"cgroup":{{json .CgroupVersion}},'
                '"driver":{{json .CgroupDriver}},"security":{{json .SecurityOptions}}}',
            )
        ),
        "serviceImage": fixture.docker("image", "inspect", "--format", "{{.Id}}", topology.image),
        "database": database,
        "agents": [
            {"name": agent.name, "owner": agent.owner.index, "finite": agent.finite}
            for agent in topology.agents
        ],
    }


def wait_ready(
    processes: list[subprocess.Popen[bytes]], paths: list[Path], deadline: float
) -> None:
    """Refuse to measure when a controller is not ready at the planned start."""
    while True:
        found = read_records(paths)
        if len(found["ready"]) == len(paths):
            return
        if found["crash"] or any(process.poll() not in {None, 0} for process in processes):
            raise RuntimeError("load_controller_failed")
        if time.time() > deadline:
            raise RuntimeError("load_controllers_late")
        time.sleep(0.5)


def measure(topology: LoadTopology, profile: LoadProfile, output: Path) -> dict[str, Any]:
    """Drive one complete run against running services, and write its report."""
    output.mkdir(mode=0o700, parents=True)
    with tempfile.TemporaryDirectory(prefix="mycelial-load-") as name:
        directory = Path(name)
        paths = write_specs(topology, directory, profile)
        samples = Samples(topology, output / "samples.jsonl")
        processes: list[subprocess.Popen[bytes]] = []
        try:
            for path in paths:
                with (output / (path.stem + ".log")).open("xb") as log:
                    processes.append(
                        subprocess.Popen(  # noqa: S603 - this interpreter and this module
                            [sys.executable, "-m", "tests.integration.load_agents", str(path)],
                            cwd=ROOT,
                            stdout=log,
                            stderr=log,
                        )
                    )
            wait_ready(processes, paths, time.time() + READY_SECONDS)
            begin = time.time() + 2
            end = begin + profile.warm_up_seconds + profile.measure_seconds
            # A rename makes the complete file visible in one step.
            (directory / "start.new").write_text(json.dumps({"begin": begin, "end": end}))
            (directory / "start.new").rename(directory / "start")
            samples.start()
            print(f"load: {profile.name} run started", flush=True)
            settled = end + STATUS_PAUSE_SECONDS + profile.status_burst_seconds + SETTLE_SECONDS
            while time.time() < settled:
                time.sleep(1)
                found = read_records(paths) if int(time.time()) % 10 == 0 else {}
                if found.get("crash"):
                    print("load: a controller stopped; the run fails", flush=True)
                    break
                if (
                    time.time() > end + STATUS_PAUSE_SECONDS + 5 + profile.status_burst_seconds
                    and all(
                        queue_counts(agent.operator)["tasks"] == 0 for agent in topology.providers
                    )
                ):
                    break
            (directory / "stop").touch()
            for process in processes:
                process.wait(timeout=60)
        finally:
            for process in processes:
                if process.poll() is None:
                    process.send_signal(signal.SIGKILL)
                    process.wait()
            samples.close()
            # The records have identifiers and times only, never credentials or content.
            for path in paths:
                record = path.with_suffix(".records")
                if record.exists():
                    (output / (path.stem + ".jsonl")).write_bytes(record.read_bytes())
        found = read_records(paths)
    records = build_records(topology, profile, samples, found, begin)
    report = evaluate(profile, records, slots=profile.limits()["runningTaskLimit"])
    report["sampleFailures"] = samples.failures
    (output / "tasks.json").write_text(json.dumps([vars(task) for task in records.tasks]))
    (output / "reassessments.json").write_text(json.dumps(records.reassessments))
    (output / "manifest.json").write_text(
        json.dumps(host_manifest(topology, profile), indent=2) + "\n"
    )
    (output / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return report


def show(report: dict[str, Any]) -> None:
    """Print each check on one line."""
    for gate in report["gates"]:
        mark = "ok  " if gate["passed"] else "FAIL"
        print(f"  {mark} {gate['name']}: {gate['value']} (limit {gate['limit']})")
    print("load: the run " + ("passed" if report["passed"] else "FAILED"), flush=True)


def main() -> None:
    """Run each measurement with its own new services."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=sorted(PROFILES), required=True)
    parser.add_argument("--runs", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True, help="a new directory")
    parser.add_argument("--warm-up", type=int, help="seconds; only for the small profile")
    parser.add_argument("--measure", type=int, help="seconds; only for the small profile")
    options = parser.parse_args()
    profile = PROFILES[options.profile]
    if options.warm_up is not None or options.measure is not None:
        if profile.name != "small":
            parser.error("only the small profile can have other times")
        profile = replace(
            profile,
            warm_up_seconds=options.warm_up or profile.warm_up_seconds,
            measure_seconds=options.measure or profile.measure_seconds,
        ).checked()
    if options.runs < 1:
        parser.error("--runs must be 1 or more")
    image = os.environ.get("MYCELIAL_SERVICE_IMAGE")
    if not image:
        parser.error("set MYCELIAL_SERVICE_IMAGE")
    options.output.mkdir(mode=0o700, parents=True)
    passed = True
    for number in range(1, options.runs + 1):
        topology = LoadTopology(profile, image)
        try:
            topology.start()
            report = measure(topology, profile, options.output.resolve() / f"run-{number}")
        finally:
            topology.close()
        print(f"load: run {number} of {options.runs}")
        show(report)
        passed = passed and report["passed"]
    raise SystemExit(0 if passed else 1)


if __name__ == "__main__":
    main()
