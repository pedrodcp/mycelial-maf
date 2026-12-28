"""Run one process with separately bounded public and control TLS listeners.

The maintained Uvicorn H11 protocol owns HTTP/ASGI framing. Standard-library
accept/SSL APIs reserve capacity before TLS allocation, so slow ordinary sockets
cannot consume control slots or create unbounded pending handshake tasks.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import socket
import ssl
from collections import Counter
from pathlib import Path
from typing import Any
from uuid import UUID

import uvicorn
from sqlalchemy.exc import SQLAlchemyError
from uvicorn.protocols.http.h11_impl import H11Protocol
from uvicorn.server import ServerState

from mycelial.services.agent_configuration import load_agent_profile
from mycelial.services.allocations import AllocationStore
from mycelial.services.approvals import ApprovalStore
from mycelial.services.artifacts import ArtifactStore
from mycelial.services.authority import AuthorityStore, LiveAuthority
from mycelial.services.configuration_claims import ConfigurationClaimStore
from mycelial.services.coordinator import DeliveryCoordinator
from mycelial.services.database import DatabasePools
from mycelial.services.delivery import DeliveryStore
from mycelial.services.disclosure_offers import DisclosureInbox
from mycelial.services.disclosures import DisclosureStore
from mycelial.services.goal_work import GoalWorkStore, GoalWorkTracker
from mycelial.services.goals import GoalStore
from mycelial.services.http import BoundedIngress, IngressCapacity, create_app
from mycelial.services.knowledge import KnowledgeStore
from mycelial.services.membership_publisher import MembershipPublisher, load_publisher_profile
from mycelial.services.network import NetworkStore
from mycelial.services.network_client import NetworkClient
from mycelial.services.network_configuration import NetworkConfigurationSourceFactory
from mycelial.services.peer_configuration import PeerAuthorityClients
from mycelial.services.performance import PerformanceStore
from mycelial.services.policy import PolicyStore
from mycelial.services.received_artifacts import ReceivedArtifacts
from mycelial.services.received_results import ReceivedResults
from mycelial.services.received_transfer import ReceivedTransfers
from mycelial.services.recovery_accounting_changes import AccountingCapture
from mycelial.services.recovery_authority import AuthorityCapture
from mycelial.services.recovery_child_changes import ChildCapture
from mycelial.services.recovery_delivery_changes import DeliveryCapture
from mycelial.services.recovery_relay_reclaim import RelayReclaimer
from mycelial.services.recovery_retention_quota import publish_retention_quota_refund
from mycelial.services.recovery_session_changes import SessionCapture
from mycelial.services.retention import RetentionStore
from mycelial.services.runtime import ServiceRuntime
from mycelial.services.settings import ServiceFault, ServiceSettings
from mycelial.services.store import ControlStore
from mycelial.services.validation import ValidationStore
from mycelial.services.work import WorkStore
from mycelial.services.work_contracts import WorkContracts
from mycelial.services.worker_catalog import WorkerCatalog
from mycelial.services.workers import WorkerStore


class DeadlineH11Protocol(H11Protocol):
    """Bound complete HTTP request lifetimes, including continuously trickled headers."""

    def __init__(self, config: uvicorn.Config, state: ServerState) -> None:
        """Track actual transport closure separately from request cancellation."""
        super().__init__(config, state, {})
        self._deadline: asyncio.TimerHandle | None = None
        self.closed: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        """Start the first request deadline after the bounded TLS handshake."""
        if not isinstance(transport, asyncio.Transport):
            raise TypeError("http_transport_required")
        super().connection_made(transport)
        self._arm_deadline()

    def _arm_deadline(self) -> None:
        if self._deadline is not None:
            self._deadline.cancel()
        self._deadline = self.loop.call_later(10, self.transport.close)

    def on_response_complete(self) -> None:
        """Start a new bounded interval for a keep-alive request."""
        super().on_response_complete()
        self._arm_deadline()

    def connection_lost(self, exc: Exception | None) -> None:
        """Release listener capacity only when the complete connection has ended."""
        if self._deadline is not None:
            self._deadline.cancel()
        try:
            super().connection_lost(exc)
        finally:
            if not self.closed.done():
                self.closed.set_result(None)


class TLSListener:
    """Cap accepted sockets, handshakes and established connections in one permit pool.

    One source address can hold at most three quarters of the pool, so silent or
    unauthenticated connections from one address leave permits for the others.
    The address is the socket peer: callers behind one proxy or NAT share a cap.
    """

    def __init__(
        self,
        host: str,
        port: int,
        capacity: int,
        context: ssl.SSLContext,
        config: uvicorn.Config,
        state: ServerState,
    ) -> None:
        """Bind one explicit listener; capacity is reserved before the next accept."""
        self.context, self.config, self.state = context, config, state
        self.permits = asyncio.Semaphore(capacity)
        self.source_capacity = max(1, capacity - max(1, capacity // 4))
        # Holds only sources with an open connection, so capacity bounds its size.
        self.sources: Counter[str] = Counter()
        self.connections: set[asyncio.Task[None]] = set()
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            self.socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.socket.bind((host, port))
            self.socket.listen(capacity)
            self.socket.setblocking(False)
        except OSError:
            self.socket.close()
            raise ServiceFault("service_listener_unavailable") from None

    async def accept(self) -> None:
        """Never create more handshake/connection tasks than the configured bound."""
        while True:
            await self.permits.acquire()
            try:
                connection, address = await asyncio.get_running_loop().sock_accept(self.socket)
            except BaseException:
                self.permits.release()
                raise
            source = address[0]
            if self.sources[source] >= self.source_capacity:
                # Refuse before the handshake: waiting here would hold the permit.
                connection.close()
                self.permits.release()
                continue
            self.sources[source] += 1
            task = asyncio.create_task(self._connection(connection, source))
            self.connections.add(task)
            task.add_done_callback(self.connections.discard)

    async def _connection(self, connection: socket.socket, source: str) -> None:
        transport: asyncio.BaseTransport | None = None
        try:
            transport, protocol = await asyncio.get_running_loop().connect_accepted_socket(
                lambda: DeadlineH11Protocol(self.config, self.state),
                connection,
                ssl=self.context,
                ssl_handshake_timeout=5,
                ssl_shutdown_timeout=2,
            )
            await protocol.closed
        except OSError, TimeoutError:
            pass
        finally:
            if transport is not None:
                transport.close()
            connection.close()
            self.sources[source] -= 1
            if not self.sources[source]:
                del self.sources[source]
            self.permits.release()

    async def close(self) -> None:
        """Close the listening socket and cancel the finite set of owned connections."""
        self.socket.close()
        tasks = list(self.connections)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def _configuration(application: BoundedIngress) -> uvicorn.Config:
    config = uvicorn.Config(
        application,
        workers=1,
        http=DeadlineH11Protocol,
        ws="none",
        proxy_headers=False,
        server_header=False,
        access_log=False,
        log_config=None,
        log_level="critical",
        lifespan="off",
        timeout_keep_alive=2,
        h11_max_incomplete_event_size=16384,
    )
    config.load()
    return config


async def _serve(
    settings: ServiceSettings,
    applications: tuple[BoundedIngress, BoundedIngress],
    context: ssl.SSLContext,
    coordinator: DeliveryCoordinator | None = None,
    authority: LiveAuthority | None = None,
    publisher: MembershipPublisher | None = None,
    work: WorkStore | None = None,
    workers: WorkerStore | None = None,
    retention: RetentionStore | None = None,
    authority_capture: AuthorityCapture | None = None,
    accounting_capture: AccountingCapture | None = None,
    child_capture: ChildCapture | None = None,
    session_capture: SessionCapture | None = None,
    delivery_capture: DeliveryCapture | None = None,
    relays: RelayReclaimer | None = None,
) -> None:
    state = ServerState()
    stopped = asyncio.Event()
    loop = asyncio.get_running_loop()
    for number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(number, stopped.set)
    listeners: list[TLSListener] = []
    accepting: list[asyncio.Task[Any]] = []
    try:
        ordinary, control = (28, 4) if settings.kind == "agent" else (120, 8)
        for port, capacity, application in (
            (settings.listen_port, ordinary, applications[0]),
            (settings.control_port, control, applications[1]),
        ):
            listener = TLSListener(
                settings.listen_host, port, capacity, context, _configuration(application), state
            )
            listeners.append(listener)
            accepting.append(asyncio.create_task(listener.accept()))
        if coordinator is not None:

            async def poll() -> None:
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(coordinator.poll, control=False)
                    except ServiceFault:
                        # Storage loss invalidates the lease; the next bounded poll
                        # reconnects. No pending event is discarded or acknowledged.
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(poll()))
        if work is not None:
            goal_tracker = GoalWorkTracker(
                GoalWorkStore(GoalStore(work.store)),
                work.remote,
                roots=work.roots,
                fence=lambda connection: work.fence(connection, None),
            )

            async def admit_work() -> None:
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(work.poll, control=False)
                        await applications[0].capacity.run(work.delegation.poll, control=False)
                    except ServiceFault:
                        # Admission independently fences the same generation. The
                        # lease heartbeat continues while bounded peer I/O waits.
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(admit_work()))

            async def reconcile_goal_work() -> None:
                # Slow or unavailable peers must not stall local work admission.
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(goal_tracker.poll, control=False)
                    except ServiceFault:
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(reconcile_goal_work()))
        if retention is not None:

            async def observe_retention() -> None:
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(retention.poll, control=False)
                    except ServiceFault:
                        # Read guards remain independent; stale/unavailable status
                        # cannot become a claim that physical cleanup succeeded.
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=30)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(observe_retention()))
            if settings.recovery_journal_profile is not None:

                async def publish_retention_evidence() -> None:
                    # This fixed task is independent of observe_retention: slow
                    # custody cannot delay its next batch of required cleanup.
                    while not stopped.is_set():
                        try:
                            await applications[0].capacity.run(
                                retention.publish_recovery, control=False
                            )
                        except ServiceFault:
                            # Durable SQL proofs and local failure status remain
                            # available for bounded, idempotent publication retry.
                            pass
                        try:
                            await asyncio.wait_for(stopped.wait(), timeout=1)
                        except TimeoutError:
                            pass

                accepting.append(asyncio.create_task(publish_retention_evidence()))
        if authority_capture is not None:

            async def publish_authority_evidence() -> None:
                # Custody retries must not take the control slots used for denial.
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(
                            authority_capture.publish_pending, control=False
                        )
                    except ServiceFault:
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(publish_authority_evidence()))
        if accounting_capture is not None:

            async def publish_accounting_evidence() -> None:
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(
                            accounting_capture.publish_due, control=False
                        )
                    except ServiceFault, SQLAlchemyError:
                        pass
                    if retention is not None:
                        try:
                            await applications[0].capacity.run(
                                lambda: publish_retention_quota_refund(retention.store),
                                control=False,
                            )
                        except ServiceFault:
                            pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(publish_accounting_evidence()))
        if child_capture is not None:

            async def publish_child_evidence() -> None:
                # Resume committed child relays; never repeat the owning mutation.
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(child_capture.publish_due, control=False)
                    except ServiceFault, SQLAlchemyError:
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(publish_child_evidence()))
        if session_capture is not None:

            async def publish_session_evidence() -> None:
                # Resume committed session relays; never repeat the owning
                # mutation, re-issue a channel or release a hold.
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(
                            session_capture.publish_due, control=False
                        )
                    except ServiceFault, SQLAlchemyError:
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(publish_session_evidence()))
        if delivery_capture is not None:

            async def publish_delivery_evidence() -> None:
                # Resume committed delivery relays, then adopt a bounded page set
                # of pre-enrollment rows (X1, decision 13). Neither step reruns a
                # handler, re-sends a message, re-admits a receipt or releases a
                # queue slot; a failure leaves dependents denied until a later poll.
                while not stopped.is_set():
                    for step in (delivery_capture.publish_due, delivery_capture.adopt_due):
                        try:
                            await applications[0].capacity.run(step, control=False)
                        except ServiceFault, SQLAlchemyError:
                            pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(publish_delivery_evidence()))
        if relays is not None:

            async def reclaim_relays() -> None:
                # Free published relays that custody holds. A failure frees nothing;
                # the saved batch resumes at a later poll or after a restart.
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(relays.reclaim_due, control=False)
                    except ServiceFault, SQLAlchemyError:
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(reclaim_relays()))
        if workers is not None:

            async def execute_work() -> None:
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(workers.poll, control=False)
                    except ServiceFault, SQLAlchemyError:
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(execute_work()))
        if authority is not None:

            async def reconcile() -> None:
                while not stopped.is_set():
                    started = loop.time()
                    try:
                        await applications[0].capacity.run(authority.reconcile, control=True)
                    except ServiceFault:
                        pass
                    try:
                        await asyncio.wait_for(
                            stopped.wait(), timeout=max(0.01, 5 - (loop.time() - started))
                        )
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(reconcile()))
        if publisher is not None:

            async def publish_changes() -> None:
                while not stopped.is_set():
                    try:
                        await applications[0].capacity.run(publisher.poll, control=True)
                    except ServiceFault:
                        pass
                    try:
                        await asyncio.wait_for(stopped.wait(), timeout=1)
                    except TimeoutError:
                        pass

            accepting.append(asyncio.create_task(publish_changes()))
        stopping = asyncio.create_task(stopped.wait())
        await asyncio.wait([*accepting, stopping], return_when=asyncio.FIRST_COMPLETED)
        for task in accepting:
            if task.done() and not task.cancelled() and task.exception() is not None:
                raise ServiceFault("service_listener_failed") from None
        stopping.cancel()
        await asyncio.gather(stopping, return_exceptions=True)
    finally:
        for task in accepting:
            task.cancel()
        await asyncio.gather(*accepting, return_exceptions=True)
        for listener in listeners:
            await listener.close()
        pending = list(state.tasks)
        if pending:
            _, remaining = await asyncio.wait(pending, timeout=10)
            for task in remaining:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        for number in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(number)


def serve(settings: ServiceSettings) -> None:
    """Check authority/TLS before binding; run no migration, replica or worker launcher."""
    pools = DatabasePools(settings.database, settings.kind)
    runtime: ServiceRuntime | None = None
    network_client: NetworkClient | None = None
    network_session = None
    peer_clients = None
    work = None
    workers = None
    received_transfers: ReceivedTransfers | None = None
    publisher = None
    configuration_sources = None
    applications: tuple[BoundedIngress, BoundedIngress] | None = None
    try:
        store = ControlStore(pools, settings)
        ordinary_state = ControlStore(pools, settings, control=False)
        from mycelial.launcher_http import LauncherClient, LauncherConnection
        from mycelial.services.settings import _read_file

        launcher = None
        if settings.launcher_connection is not None:
            launcher = LauncherClient(
                LauncherConnection.model_validate_json(
                    _read_file(Path(settings.launcher_connection), 65536, private=True)
                )
            )
        runtime = ServiceRuntime(
            settings,
            store,
            ordinary_state=ordinary_state,
            admission_check=store.check_work_ready,
            confinement_check=launcher.ready if launcher is not None else None,
        )
        runtime.startup()
        if settings.recovery_accounting_journal_profile is not None:
            store.accounting.enroll()
        if settings.kind == "agent" and settings.recovery_journal_profile is not None:
            store.child.enroll()
            # Session capture signs under the provider work enrollment (ticket 47).
            store.session.enroll()
            # Delivery capture pins its own enrollment (ticket 48 decision 2).
            store.delivery_changes.enroll()
        if settings.recovery_action_journal_profile is not None:
            store.actions.enroll()
        for name in ("uvicorn.error", "uvicorn.access", "uvicorn.asgi"):
            logging.getLogger(name).disabled = True
        if settings.membership_publisher_profile is not None:
            publisher_profile = load_publisher_profile(Path(settings.membership_publisher_profile))
            publisher = MembershipPublisher(store, publisher_profile)
            if settings.kind == "network":
                configuration_sources = NetworkConfigurationSourceFactory(store, publisher_profile)
        network = (
            NetworkStore(store, source_factory=configuration_sources)
            if settings.kind == "network"
            else None
        )
        delivery = DeliveryStore(store) if settings.kind == "agent" else None
        authority_store = AuthorityStore(store) if settings.kind == "agent" else None
        authority = None
        if settings.network_agent_profile is not None and settings.network_origin is not None:
            profile = load_agent_profile(Path(settings.network_agent_profile))
            if (
                str(profile.agent_id) != settings.instance_id
                or str(profile.network_id) != settings.network_id
            ):
                raise ServiceFault("network_identity_binding_mismatch")
            tls = ssl.create_default_context(cafile=settings.network_ca_file)
            network_session = profile.token_client(tls)
            network_client = NetworkClient(
                settings.network_origin, UUID(settings.network_id), network_session, tls=tls
            )
            if authority_store is not None:
                if settings.network_issuer is None:
                    raise ServiceFault("configured_network_issuer_required")
                authority = LiveAuthority(
                    authority_store,
                    network_client,
                    issuer=settings.network_issuer,
                    principal=profile.principal_id,
                )
        disclosure_inbox = None
        if settings.peer_agent_profile is not None:
            peer_clients = PeerAuthorityClients(store)
            disclosure_inbox = DisclosureInbox(
                store, peer_clients.clients, authority, outgoing_guard=peer_clients.assert_current
            )
        coordinator = (
            DeliveryCoordinator(delivery, authority=authority) if delivery is not None else None
        )
        if disclosure_inbox is not None and peer_clients is not None and coordinator is not None:
            work = WorkStore(
                store,
                WorkContracts(settings.instance_id, settings.work_contract_profile),
                disclosure_inbox,
                peer_clients,
                authority,
                fence=coordinator.fence,
                fence_under_storage=coordinator.fence_under_storage,
            )
        received: ReceivedArtifacts | None = None
        if (
            work is not None
            and disclosure_inbox is not None
            and settings.artifact_volume is not None
            and settings.worker_staging_root is not None
        ):
            # Ticket 58: disclosed task-input bytes arrive over the approved peer
            # artifact routes and are staged read-only for installed handlers.
            received = ReceivedArtifacts(
                ArtifactStore(store, Path(settings.artifact_volume)),
                disclosure_inbox.recipient,
                work.continuation,
            )
            received_transfers = ReceivedTransfers(
                received, results=ReceivedResults(store, disclosure_inbox.recipient)
            )
        if work is not None:
            workers = WorkerStore(
                work,
                WorkerCatalog(
                    settings.worker_catalog, restricted=settings.profile == "restricted_linux"
                ),
                launcher=launcher,
                received=received,
                staging_root=(
                    Path(settings.worker_staging_root)
                    if received is not None and settings.worker_staging_root is not None
                    else None
                ),
            )
        retention = RetentionStore(store)
        capacity = IngressCapacity(log_descriptor=1)
        applications = (
            create_app(
                runtime,
                listener="public",
                capacity=capacity,
                network=network,
                delivery=delivery,
                authority=authority_store,
                policy=PolicyStore(store) if settings.kind == "agent" else None,
                approvals=ApprovalStore(store) if settings.kind == "agent" else None,
                goals=GoalStore(store) if settings.kind == "agent" else None,
                knowledge=KnowledgeStore(store) if settings.kind == "agent" else None,
                performance=PerformanceStore(store) if settings.kind == "agent" else None,
                validations=ValidationStore(store) if settings.kind == "agent" else None,
                retention=retention,
                disclosure_inbox=disclosure_inbox,
                work=work,
                workers=workers,
                received_transfers=received_transfers,
                disclosures=DisclosureStore(store, authority) if settings.kind == "agent" else None,
                configuration_claims=ConfigurationClaimStore(store, authority)
                if settings.kind == "agent"
                else None,
                allocations=AllocationStore(
                    GoalStore(store), authority, parents=work.remote if work else None
                )
                if settings.kind == "agent"
                else None,
            ),
            create_app(
                runtime,
                listener="control",
                capacity=capacity,
                network=network,
                delivery=delivery,
                authority=authority_store,
                policy=PolicyStore(store) if settings.kind == "agent" else None,
                approvals=ApprovalStore(store) if settings.kind == "agent" else None,
                goals=GoalStore(store) if settings.kind == "agent" else None,
                knowledge=KnowledgeStore(store) if settings.kind == "agent" else None,
                performance=PerformanceStore(store) if settings.kind == "agent" else None,
                validations=ValidationStore(store) if settings.kind == "agent" else None,
                retention=retention,
                disclosure_inbox=disclosure_inbox,
                work=work,
                workers=workers,
                received_transfers=received_transfers,
                disclosures=DisclosureStore(store, authority) if settings.kind == "agent" else None,
                configuration_claims=ConfigurationClaimStore(store, authority)
                if settings.kind == "agent"
                else None,
                allocations=AllocationStore(
                    GoalStore(store), authority, parents=work.remote if work else None
                )
                if settings.kind == "agent"
                else None,
            ),
        )
        asyncio.run(
            _serve(
                settings,
                applications,
                settings.tls_context(),
                coordinator,
                authority,
                publisher,
                work,
                workers,
                retention,
                AuthorityCapture(store) if settings.recovery_authority_journal_profile else None,
                store.accounting if settings.recovery_accounting_journal_profile else None,
                store.child
                if settings.kind == "agent" and settings.recovery_journal_profile
                else None,
                store.session
                if settings.kind == "agent" and settings.recovery_journal_profile
                else None,
                store.delivery_changes
                if settings.kind == "agent" and settings.recovery_journal_profile
                else None,
                store.relays
                if settings.recovery_accounting_journal_profile
                or settings.recovery_action_journal_profile
                or (settings.kind == "agent" and settings.recovery_journal_profile)
                else None,
            )
        )
    finally:
        if applications is not None:
            applications[0].close()
        elif runtime is not None:
            runtime.close()
        if publisher is not None:
            publisher.close()
        if configuration_sources is not None:
            configuration_sources.close()
        if workers is not None:
            workers.close()
        if work is not None:
            work.close()
        if peer_clients is not None:
            peer_clients.close()
        if network_client is not None:
            network_client.close()
        if network_session is not None:
            network_session.close()
        pools.close()
