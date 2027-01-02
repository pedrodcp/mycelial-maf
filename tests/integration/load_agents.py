"""Drive the goals and the traffic of the load test from separate processes.

The installed service has no loop that evaluates goals or plans work. An application
supplies this controller (see ``docs/toolchain/goals.md``). This module is the
controller of the load test: it uses the installed stores and HTTPS clients of each
agent, with the credentials of that agent only.

``python -m tests.integration.load_agents SPEC`` reads one private file. It writes one
JSON record per line. It ends when the stop file of the test exists.
"""

from __future__ import annotations

import hashlib
import json
import ssl
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import rfc8785
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.identity.models import AuthenticatedIdentity, IdentityUnavailable
from mycelial.services.agent_configuration import load_agent_profile, load_token_client
from mycelial.services.allocation_client import AllocationClient
from mycelial.services.authority import AuthorityStore, LiveAuthority
from mycelial.services.database import DatabasePools
from mycelial.services.delivery_client import DeliveryClient
from mycelial.services.goal_outcomes import GoalEvidence, GoalOutcomeStore
from mycelial.services.goals import GoalStore
from mycelial.services.network_client import NetworkClient
from mycelial.services.origins import OriginStore, RegisteredContent
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services.planning import PlanningStore, PlanStepSession, StepEvidence
from mycelial.services.reassessment import GoalController
from mycelial.services.requester import WorkPeer, WorkRequester
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore
from mycelial.services.work_client import WorkClient
from mycelial.services.worker_catalog import WorkerCatalog
from tests.integration.load_topology import EVENT_SIGNALS, EVENT_SOURCE, EVENT_TYPE, expected_output
from tools.load_profile import INPUT_BYTES, PARALLEL_STEPS, PLAN_STEPS

TERMINAL_TASKS = {"completed", "failed", "cancelled", "expired"}
TERMINAL_GOALS = {"achieved", "failed", "cancelled", "expired"}
TASK_POLL_SECONDS = 0.5
LOOP_SECONDS = 0.25
# A goal check has two seconds, and it starts a Python process. Forty at one time are too slow.
START_SPREAD_SECONDS = 20
# A goal of eight steps needs a small part of this time.
GOAL_LIMIT_SECONDS = 300


class Recorder:
    """Write complete lines from many threads to the private record of this process."""

    def __init__(self, path: Path) -> None:
        """Create a new file. An old record is never extended."""
        self._stream = path.open("x", encoding="utf-8")
        self._lock = threading.Lock()

    def write(self, kind: str, **values: Any) -> None:
        """Add one record with the time of this host."""
        line = json.dumps({"kind": kind, "at": time.time(), **values}, separators=(",", ":"))
        with self._lock:
            self._stream.write(line + "\n")
            self._stream.flush()

    def close(self) -> None:
        """End the record."""
        self._stream.close()


def fault_code(error: Exception) -> str:
    """Return a public code only. A record never has private exception text."""
    return error.code if isinstance(error, ServiceFault) else type(error).__name__


class TimedWorkClient(WorkClient):
    """Record when each work request leaves, after all permission checks of the requester."""

    record: Recorder

    def deliver(
        self, message: dict[str, Any], *, disclosure_receipt: UUID | None = None
    ) -> dict[str, Any]:
        """Record the time first, and then send the unchanged message."""
        if message["kind"] == "work.request":
            self.record.write("released", request=message["payload"]["requestId"])
        return super().deliver(message, disclosure_receipt=disclosure_receipt)


class Agent:
    """Hold the installed stores and clients of one agent."""

    def __init__(self, spec: dict[str, Any], record: Recorder) -> None:
        """Open the agent's own database role and its two network identities."""
        self.spec, self.record = spec, record
        self.name: str = spec["name"]
        settings = self.settings = ServiceSettings.model_validate(spec["settings"])
        self.identifier = UUID(settings.instance_id)
        assert settings.network_agent_profile and settings.network_origin
        assert settings.network_issuer
        self.pools = DatabasePools(settings.database, "agent")
        self.store = ControlStore(self.pools, settings)
        profile = load_agent_profile(Path(settings.network_agent_profile))
        self.network_session = profile.token_client(
            ssl.create_default_context(cafile=settings.network_ca_file)
        )
        tls = ssl.create_default_context(cafile=settings.peer_ca_file)
        self.network = NetworkClient(
            settings.network_origin, profile.network_id, self.network_session, tls=tls
        )
        self.owner = AuthenticatedIdentity(
            UUID(spec["ownerPrincipal"]), self.identifier, "load", "fresh"
        )
        peer = AuthenticatedIdentity(profile.principal_id, self.identifier, "load", "fresh")
        self.goals = GoalStore(self.store)
        self.origins = OriginStore(self.store)
        # goal -> (facts, reference, end of the evidence)
        self.facts: dict[UUID, tuple[bool, dict[str, Any], datetime]] = {}
        self.steps: dict[tuple[UUID, str], StepEvidence] = {}
        catalog = WorkerCatalog(spec["catalog"])
        self.planner = PlanningStore(
            self.goals,
            catalog=catalog,
            peer_identity=peer,
            evidence=self._step,
        )
        self.controller = GoalController(
            self.planner,
            self.owner,
            outcomes=GoalOutcomeStore(self.planner, evidence=self._evidence),
        )
        self.work_pools: DatabasePools | None = None
        self.peers: PeerAuthorityClients | None = None
        self.clients: dict[UUID, WorkClient] = {}
        self.units: AllocationClient | None = None
        if spec["finite"]:
            # The threads of the finite goals have their own small connection pool. Thus
            # they do not take the connections of the thread that evaluates the goals.
            self.work_pools = DatabasePools(settings.database, "agent")
            store = ControlStore(self.work_pools, settings)
            self.goals, self.origins = GoalStore(store), OriginStore(store)
            self.work = PlanningStore(
                self.goals, catalog=catalog, peer_identity=peer, evidence=self._step
            )
            self.peers = PeerAuthorityClients(store)
            for identifier, origin in settings.peer_authorities.items():
                if UUID(identifier) != self.identifier:
                    client = TimedWorkClient(
                        origin, UUID(identifier), self.identifier, self.peers.session, tls=tls
                    )
                    client.record = record
                    self.clients[UUID(identifier)] = client
            self.units = AllocationClient(
                settings.public_origin, self.identifier, self.peers.session, tls=tls
            )
            self.requester = WorkRequester(
                store,
                network=self.network,
                peers={
                    identifier: WorkPeer(client, self.peers.clients[identifier])
                    for identifier, client in self.clients.items()
                },
                units={self.identifier: self.units},
                originals={self.identifier: self.peers.clients[self.identifier]},
                authority=LiveAuthority(
                    AuthorityStore(store),
                    self.network,
                    issuer=settings.network_issuer,
                    principal=profile.principal_id,
                ),
                context_authority=self.work.scope,
                compatibility_only=True,
            )
        self.seen: set[UUID] = set()
        self.calls = 0

    def call[T](self, operation: str, function: Callable[[], T]) -> T | None:
        """Count one call. Record a refusal, and let the next loop try again."""
        self.calls += 1
        try:
            return function()
        except (ServiceFault, IdentityUnavailable, SQLAlchemyError) as error:
            self.record.write("error", agent=self.name, operation=operation, code=fault_code(error))
            return None

    def _step(self, connection: Connection, goal: UUID, step: str) -> StepEvidence | None:
        return self.steps.get((goal, step))

    def _evidence(self, connection: Connection, goal: UUID) -> GoalEvidence:
        found = self.facts.get(goal)
        if found is None:
            raise ServiceFault("goal_evidence_missing", 409)
        done, reference, until = found
        return GoalEvidence({"done": done, "goal": str(goal)}, (reference,), until, not done)

    def content(self, value: Any, seconds: int) -> RegisteredContent:
        """Keep one private original of this owner."""
        return self.origins.register_original(
            self.owner,
            uuid4(),
            rfc8785.dumps(value),
            classification="internal",
            delete_by=datetime.now(UTC) + timedelta(seconds=seconds),
            allow_minimal_control=True,
        )

    def reference(self, content: RegisteredContent) -> dict[str, Any]:
        """Name one private original."""
        return {
            "ownerAgentId": str(self.identifier),
            "artifactId": str(content.artifact_id),
            "sha256": content.origin_ref["sha256"],
        }

    def set_fact(self, goal: UUID, done: bool, seconds: int) -> None:
        """Give the goal check one retained fact."""
        content = self.content({"done": done, "goal": str(goal)}, seconds)
        until = datetime.fromisoformat(content.retention["deleteBy"])
        self.facts[goal] = (done, self.reference(content), until)

    def submit(self, kind: str, **values: Any) -> UUID:
        """Submit one goal as its owner."""
        identifier = uuid4()
        self.goals.submit(
            self.owner,
            rfc8785.dumps(
                {
                    "commandId": str(uuid4()),
                    "goalId": str(identifier),
                    "goalTypeRef": self.spec["goalTypes"][kind],
                    **values,
                }
            ),
        )
        return identifier

    def start_monitor(self) -> None:
        """Start the one standing goal, with its event source and a satisfied check."""
        time.sleep(self.spec["offset"] * START_SPREAD_SECONDS)
        goal = self.submit("standing")
        self.set_fact(goal, True, self.spec["lifetimeSeconds"])
        self.controller.watch(goal)
        self.controller.subscribe(goal, UUID(self.spec["eventPrincipal"]), EVENT_SOURCE, EVENT_TYPE)
        self.controller.wake(goal)
        deadline = time.monotonic() + 60
        renewed = 0
        while self.goals.read(self.owner, goal)["satisfaction"]["state"] != "satisfied":
            if time.monotonic() > deadline:
                raise RuntimeError("standing_goal_not_ready")
            if not self.call("start", self.controller.tick):
                # A slow computer can lose one check. The store never repeats an interrupted
                # check of the same facts, so give it a new fact.
                time.sleep(1)
                renewed += 1
                self.set_fact(goal, True, self.spec["lifetimeSeconds"])
                self.controller.wake(goal)
        self.record.write("standing", agent=self.name, goal=str(goal), renewed=renewed)

    def evaluate(self) -> None:
        """Route all received events, then do all due evaluations."""
        for _ in range(100):
            if not self.call("ingest", self.controller.ingest):
                break
        for _ in range(100):
            if not self.call("tick", self.controller.tick):
                break
            self._record_evaluations()

    def _record_evaluations(self) -> None:
        with self.pools.ordinary.begin() as connection:
            rows = connection.execute(
                text(
                    "SELECT evaluation_id FROM control.goal_evaluations WHERE state='done' "
                    "ORDER BY created_at DESC LIMIT 8"
                )
            ).scalars()
            new = [row for row in rows if row not in self.seen]
        for row in new:
            self.seen.add(row)
            self.record.write("evaluated", evaluation=str(row))

    def poll_membership(self) -> None:
        """Measure one current membership query of this agent."""
        started = time.time()
        clock = time.monotonic()
        outcome = "ok"
        try:
            self.network.status([self.identifier])
        except (ServiceFault, IdentityUnavailable) as error:
            outcome = fault_code(error)
        self.record.write(
            "membership", sent=started, seconds=time.monotonic() - clock, outcome=outcome
        )

    def close(self) -> None:
        """Close the clients and the two pools."""
        for client in self.clients.values():
            client.close()
        if self.units is not None:
            self.units.close()
        if self.peers is not None:
            self.peers.close()
        self.network.close()
        self.network_session.close()
        if self.work_pools is not None:
            self.work_pools.close()
        self.pools.close()


class FiniteGoal:
    """Do one plan of eight steps. A refusal changes nothing, so each call can repeat."""

    def __init__(self, agent: Agent, number: int, pool: ThreadPoolExecutor) -> None:
        """Submit the goal with 16 KiB of its own input."""
        self.agent, self.started, self.pool = agent, time.time(), pool
        # Each open step has at most one call in progress.
        self.active: dict[str, Future[None]] = {}
        prefix = f"{agent.name}-{number}-"
        self.message = (prefix + "x" * INPUT_BYTES)[: INPUT_BYTES - 64]
        self.output = expected_output(self.message)
        self.output_sha256 = expected_digest(self.output)
        lifetime = agent.spec["goalSeconds"]
        value = agent.content({"message": self.message}, lifetime)
        self.goal = agent.submit("finite", inputRef=agent.reference(value))
        agent.set_fact(self.goal, False, lifetime)
        agent.controller.wake(self.goal)
        self.sessions: dict[str, PlanStepSession] = {}
        self.asked: dict[str, float] = {}
        self.dispatched: set[str] = set()
        self.tasks: dict[str, dict[str, Any]] = {}
        self.polled: dict[str, float] = {}
        self.done: set[str] = set()
        self.outcome: str | None = None
        self.woken = False

    def advance(self) -> None:
        """Start all work that is possible now. The two parallel steps use two threads."""
        for step in [step for step, call in self.active.items() if call.done()]:
            self.active.pop(step).result()
        if self.outcome is not None:
            return
        for step in self.sessions:
            if step not in self.done and step not in self.active:
                self.active[step] = self.pool.submit(self._follow, step)
        if len(self.done) == PLAN_STEPS:
            self._finish()
            return
        if len(self.sessions) - len(self.done) < PARALLEL_STEPS:
            self._begin_steps()
        self._check_goal()

    @property
    def ended(self) -> bool:
        """Tell that the goal has a result, and that no call is in progress."""
        return self.outcome is not None and not self.active

    def _check_goal(self) -> None:
        if self.outcome is not None:
            return
        view = self.agent.call("read", lambda: self.agent.goals.read(self.agent.owner, self.goal))
        if view is not None and view["lifecycle"] in TERMINAL_GOALS:
            self.outcome = view["lifecycle"]
        elif time.time() - self.started > GOAL_LIMIT_SECONDS:
            self.stop("late")

    def _begin_steps(self) -> None:
        agent = self.agent
        try:
            ready = agent.work.ready(agent.owner, self.goal)
        except (ServiceFault, SQLAlchemyError) as error:
            if fault_code(error) != "plan_unavailable":
                agent.record.write(
                    "error", agent=agent.name, operation="ready", code=fault_code(error)
                )
            return
        free = PARALLEL_STEPS - (len(self.sessions) - len(self.done))
        for step in [name for name in ready if name not in self.sessions][:free]:
            self.asked[step] = time.time()
            session = agent.call("prepare", lambda step=step: self._prepare(step))  # type: ignore[misc]
            if session is not None:
                self.sessions[step] = session

    def _prepare(self, step: str) -> PlanStepSession:
        agent = self.agent
        staged = agent.content(
            {
                "decisionMetadata": {},
                "inputDelivery": {"mode": "inline", "input": {"message": self.message}},
                "constraints": {},
            },
            agent.spec["goalSeconds"],
        )
        return agent.work.prepare_step(agent.owner, self.goal, step, staged.artifact_id)

    def _follow(self, step: str) -> None:
        agent, session = self.agent, self.sessions[step]
        task = self.tasks.get(step)
        if task is None:
            if step in self.dispatched:
                view = agent.call("advance", lambda: agent.requester.advance(session))
            else:
                view = agent.call("dispatch", lambda: agent.work.dispatch(session, agent.requester))
                if view is not None:
                    self.dispatched.add(step)
            if view is None:
                return
            if view["state"] == "accepted":
                self.tasks[step] = view["taskRef"]
                agent.record.write("accepted", step=step, seconds=time.time() - self.asked[step])
            elif view["state"] == "unfulfilled":
                agent.record.write("unfulfilled", step=step, goal=str(self.goal))
                self.stop("unfulfilled")
            return
        if time.monotonic() - self.polled.get(step, 0) < TASK_POLL_SECONDS:
            return
        self.polled[step] = time.monotonic()
        client = agent.clients[UUID(task["agentId"])]
        view = agent.call("task", lambda: client.task(UUID(task["taskId"])))
        if view is None or view["lifecycle"] not in TERMINAL_TASKS:
            return
        if view["lifecycle"] != "completed":
            agent.record.write(
                "task_failed",
                step=step,
                lifecycle=view["lifecycle"],
                reason=view.get("outcomeReason"),
            )
            self.stop("task_" + view["lifecycle"])
            return
        # The requester knows the one correct result, so it checks the exact bytes.
        correct = view.get("resultRef", {}).get("sha256") == self.output_sha256
        if not correct:
            agent.record.write("wrong_result", step=step)
            self.stop("wrong_result")
            return
        content = agent.call(
            "retain", lambda: agent.content(self.output, agent.spec["goalSeconds"])
        )
        if content is not None:
            agent.steps[self.goal, step] = StepEvidence(
                task, True, True, True, True, self.output, agent.reference(content)
            )
            self.done.add(step)

    def _finish(self) -> None:
        """Give the goal check its last fact, then wait for the checked result."""
        agent = self.agent
        if not self.woken:

            def wake() -> bool:
                # The planner frees the two places of the last steps when it reads them.
                # Without this, the next goal of this agent could not start its steps.
                agent.work.ready(agent.owner, self.goal)
                agent.set_fact(self.goal, True, agent.spec["goalSeconds"])
                agent.controller.wake(self.goal)
                return True

            self.woken = bool(agent.call("wake", wake))
        self._check_goal()

    def stop(self, reason: str) -> None:
        """Cancel a goal that can't finish. The reason goes to the report."""
        agent = self.agent

        def cancel() -> None:
            view = agent.goals.read(agent.owner, self.goal)
            if view["lifecycle"] not in TERMINAL_GOALS:
                agent.goals.change(
                    agent.owner,
                    self.goal,
                    rfc8785.dumps(
                        {
                            "commandId": str(uuid4()),
                            "goalId": str(self.goal),
                            "expectedRevision": view["revision"],
                            "command": "cancel",
                        }
                    ),
                )

        agent.call("cancel", cancel)
        self.outcome = reason

    def forget(self) -> None:
        """Write the result, then drop the local evidence of this goal."""
        agent = self.agent
        agent.record.write(
            "goal",
            goal=str(self.goal),
            outcome=self.outcome,
            started=self.started,
            seconds=time.time() - self.started,
        )
        agent.facts.pop(self.goal, None)
        for step in self.sessions:
            agent.steps.pop((self.goal, step), None)


def expected_digest(output: dict[str, str]) -> str:
    """Return the digest of the retained result bytes."""
    return hashlib.sha256(rfc8785.dumps(output)).hexdigest()


def run_agent(agent: Agent, spec: dict[str, Any], stop: Callable[[], bool]) -> None:
    """Evaluate the goals of one agent, and do its own membership polls."""
    poll = spec["pollSeconds"]
    due = spec["begin"] + agent.spec["offset"] * poll
    counted = time.time()
    while not stop():
        agent.evaluate()
        if time.time() >= due:
            agent.poll_membership()
            due = max(due + poll, time.time())
        if time.time() - counted > 5:
            counted = time.time()
            agent.record.write("calls", count=agent.calls)
            agent.calls = 0
        time.sleep(LOOP_SECONDS)
    agent.record.write("calls", count=agent.calls)


def run_goals(agent: Agent, spec: dict[str, Any], stop: Callable[[], bool]) -> None:
    """Start one finite goal per period, and replace it after its end."""
    due = spec["begin"] + agent.spec["goalOffset"]
    number, current = 0, None
    pool = ThreadPoolExecutor(max_workers=PARALLEL_STEPS, thread_name_prefix=agent.name)
    while not stop():
        now = time.time()
        if current is None and due <= now < spec["end"]:
            due += agent.spec["goalPeriod"]
            number += 1
            current = agent.call("submit", lambda number=number: FiniteGoal(agent, number, pool))  # type: ignore[misc]
        if current is not None:
            current.advance()
            if current.ended:
                current.forget()
                current = None
        time.sleep(LOOP_SECONDS)
    pool.shutdown()
    if current is not None:
        if current.outcome is None:
            current.stop("unfinished")
        current.forget()


def guarded(record: Recorder, name: str, target: Callable[[], None]) -> threading.Thread:
    """Run one loop. A crash of a loop is a failure of the test, so record it."""

    def run() -> None:
        try:
            target()
        except Exception as error:
            import traceback

            traceback.print_exc()
            record.write("crash", agent=name, code=fault_code(error))

    thread = threading.Thread(target=run, name=name)
    thread.start()
    return thread


def await_start(spec: dict[str, Any], record: Recorder, stop: Callable[[], bool]) -> bool:
    """Tell that this process is ready, then learn the common times of the run."""
    record.write("ready")
    start = Path(spec["start"])
    while not start.exists():
        if stop():
            return False
        time.sleep(0.05)
    spec.update(json.loads(start.read_text()))
    return True


def drive_agent(spec: dict[str, Any], record: Recorder, stop: Callable[[], bool]) -> None:
    """Drive one agent: one thread evaluates its goals, and one does its finite goals."""
    agent = Agent(spec["agent"], record)
    try:
        agent.start_monitor()
        if not await_start(spec, record, stop):
            return
        threads = [guarded(record, agent.name, lambda: run_agent(agent, spec, stop))]
        if agent.spec["finite"]:
            threads.append(guarded(record, agent.name, lambda: run_goals(agent, spec, stop)))
        for thread in threads:
            thread.join()
    finally:
        agent.close()


def drive_events(spec: dict[str, Any], record: Recorder, stop: Callable[[], bool]) -> None:
    """Publish the planned events at their planned times, without a wait for the answers."""
    tls = ssl.create_default_context(cafile=spec["authorities"])
    sessions = [load_token_client(**publisher, tls=tls) for publisher in spec["publishers"]]
    clients = [
        DeliveryClient(each["origin"], UUID(each["agent"]), sessions[each["publisher"]], tls=tls)
        for each in spec["receivers"]
    ]

    def publish(index: int, planned: float, burst: bool) -> None:
        name = f"{spec['run']}-{index}"
        body = rfc8785.dumps(
            {
                "sourceId": EVENT_SOURCE,
                "eventId": name,
                "typeRef": EVENT_TYPE,
                "payload": EVENT_SIGNALS[index % len(EVENT_SIGNALS)],
            }
        )
        started, clock = time.time(), time.monotonic()
        refused = 0
        while True:
            try:
                clients[index % len(clients)].publish_event(body)
                outcome = "ok"
            except (ServiceFault, IdentityUnavailable) as error:
                outcome = fault_code(error)
            # Only a refusal for load is a reason to send the same event again.
            if outcome != "rate_limited" or refused == 5:
                break
            refused += 1
            time.sleep(0.2 * 2**refused)
        record.write(
            "event",
            event=name,
            receiver=index % len(clients),
            sent=started,
            late=started - planned,
            seconds=time.monotonic() - clock,
            outcome=outcome,
            refused=refused,
            burst=burst,
        )

    try:
        if not await_start(spec, record, stop):
            return
        with ThreadPoolExecutor(max_workers=64) as pool:
            futures = []
            for index, (offset, burst) in enumerate(spec["events"]):
                planned = spec["begin"] + offset
                while (wait := planned - time.time()) > 0 and not stop():
                    time.sleep(min(wait, 0.5))
                if stop():
                    break
                futures.append(pool.submit(publish, index, planned, burst))
            for future in futures:
                future.result()
    finally:
        for client in clients:
            client.close()
        for session in sessions:
            session.close()


def drive_status_burst(spec: dict[str, Any], record: Recorder, stop: Callable[[], bool]) -> None:
    """Send the separate burst of membership queries after the measured time."""
    tls = ssl.create_default_context(cafile=spec["authorities"])
    sessions = [
        load_agent_profile(Path(each["profile"])).token_client(tls) for each in spec["members"]
    ]
    clients = [
        NetworkClient(spec["network"], UUID(spec["networkId"]), session, tls=tls)
        for session in sessions
    ]

    def ask(index: int) -> None:
        which = index % len(clients)
        started, clock = time.time(), time.monotonic()
        outcome = "ok"
        try:
            clients[which].status([UUID(spec["members"][which]["agent"])])
        except (ServiceFault, IdentityUnavailable) as error:
            outcome = fault_code(error)
        record.write(
            "status_burst", sent=started, seconds=time.monotonic() - clock, outcome=outcome
        )

    try:
        if not await_start(spec, record, stop):
            return
        with ThreadPoolExecutor(max_workers=128) as pool:
            # This burst is not part of the measured window.
            first = spec["end"] + spec["pause"]
            for index in range(spec["perSecond"] * spec["seconds"]):
                planned = first + index / spec["perSecond"]
                while (wait := planned - time.time()) > 0 and not stop():
                    time.sleep(min(wait, 0.5))
                if stop():
                    return
                pool.submit(ask, index)
    finally:
        for client in clients:
            client.close()
        for session in sessions:
            session.close()


ROLES = {"agent": drive_agent, "events": drive_events, "status": drive_status_burst}


def main() -> None:
    """Run one role from its private file, until its work or the test ends."""
    spec = json.loads(Path(sys.argv[1]).read_text())
    record = Recorder(Path(spec["record"]))
    stop_file = Path(spec["stop"])
    checked = [0.0, False]

    def stop() -> bool:
        if not checked[1] and time.monotonic() - checked[0] > 0.2:
            checked[:] = [time.monotonic(), stop_file.exists()]
        return bool(checked[1])

    try:
        ROLES[spec["role"]](spec, record, stop)
        record.write("ended")
    except Exception as error:
        import traceback

        traceback.print_exc()
        record.write("crash", agent=spec["role"], code=fault_code(error))
        raise SystemExit(1) from None
    finally:
        record.close()


if __name__ == "__main__":
    main()
