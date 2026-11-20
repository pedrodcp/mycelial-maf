"""Export an actual retained provider result through an installed owner adapter.

The owner client and local store are operator-selected and bound to the same
agent. No result reference supplied by a peer chooses content or a destination.
Exports retain actual worker input provenance and never extend its lifetime.
"""

from __future__ import annotations

import hashlib
from uuid import UUID

from sqlalchemy import text

from mycelial.identity.models import AuthenticatedIdentity
from mycelial.services.origins import OriginStore, RegisteredContent
from mycelial.services.received_results import MAX_RESULT_BYTES
from mycelial.services.recovery_collection import require_collection_profile
from mycelial.services.recovery_first_bound import require_first_bound, runtime_enrolled
from mycelial.services.recovery_records import require_record
from mycelial.services.settings import ServiceFault
from mycelial.services.store import ControlStore
from mycelial.services.wire import decode_value
from mycelial.services.worker_client import WorkerClient


def export_task_result(
    store: ControlStore,
    owner: AuthenticatedIdentity,
    client: WorkerClient,
    task: UUID,
    *,
    classification: str,
    allow_minimal_control: bool = False,
) -> RegisteredContent:
    """Register the exact completed output, with consent explicit and false by default."""
    if str(client.agent) != store.settings.instance_id:
        raise ServiceFault("result_export_unbound", 403)
    origins = OriginStore(store)
    with store.pools.ordinary.begin() as connection:
        origins._owner(connection, owner)
        require_collection_profile(store, connection)
        store.authorize(connection, owner.principal_id, "owner:records:read", owner.receiver_id)
    view = client.task(task)
    if view["lifecycle"] != "completed" or "resultRef" not in view:
        raise ServiceFault("result_unavailable", 409)
    data = client.result(task)
    if len(data) > MAX_RESULT_BYTES:
        raise ServiceFault("payload_too_large", 413)
    decode_value(data, max_bytes=MAX_RESULT_BYTES)
    reference = view["resultRef"]
    if (
        reference["ownerAgentId"] != store.settings.instance_id
        or hashlib.sha256(data).hexdigest() != reference["sha256"]
    ):
        raise ServiceFault("result_export_unbound", 403)
    with store.pools.ordinary.begin() as connection:
        origins._owner(connection, owner)
        require_record(store, connection, "worker_result", str(task))
        first = require_first_bound(store, connection, "worker_result", task, content=data)
        if first is None and (
            store.settings.recovery_journal_profile is not None
            or runtime_enrolled(connection, network=False)
        ):
            raise ServiceFault("received_capture_unavailable", 409)
        row = (
            connection.execute(
                text(
                    "SELECT r.*,j.result_id FROM control.worker_result_retention r "
                    "JOIN control.worker_jobs j USING(task_id) WHERE r.task_id=:task"
                ),
                {"task": task},
            )
            .mappings()
            .one_or_none()
        )
        if row is None or str(row["result_id"]) != reference["artifactId"]:
            raise ServiceFault("result_export_unbound", 403)
        sources: tuple[UUID, ...] = tuple(row["source_ids"])
        bound = row["delete_by"]
    return origins.register_task_derivation(
        owner,
        task,
        UUID(reference["artifactId"]),
        data,
        sources=sources,
        classification=classification,
        delete_by=bound,
        allow_minimal_control=allow_minimal_control,
        content_class="result",
    )
