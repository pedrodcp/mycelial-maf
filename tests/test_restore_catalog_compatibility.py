"""Keep frozen archive catalogues compatible without accepting unknown formats."""

from __future__ import annotations

import hashlib
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

import pytest
import rfc8785

from mycelial.services.backup_decryption import QuarantineArchiveMetadata
from mycelial.services.restore_records import ControlRecordReader
from mycelial.services.settings import ServiceFault

# Deliberately frozen fixture names: importing the current catalogue here would
# silently rewrite the old archive whenever new source classifications appear.
_V33_CONTROL_FAMILIES = """
    instance
    principals
    network_authority
    storage_usage
    proof_replay
    commands
    publication_usage
    memberships
    directory_entries
    capabilities
    storage_pressure
    event_sources
    delivery_usage
    delivery_publishers
    coordinator
    inbox
    outbox
    membership_observations
    identity_revocations
    membership_receivers
    membership_change_events
    membership_events
    membership_publishers
    definitions
    activation_slots
    definition_activations
    broker_actions
    approvals
    goals
    request_allocations
    origin_contents
    disclosure_decisions
    disclosure_sends
    disclosure_offers
    work_searches
    work_attempts
    work_capacity
    work_contracts
    work_requests
    work_tasks
    worker_jobs
    worker_evidence
    task_scheduling
    worker_history
    worker_checkpoints
    recovery_decisions
    action_reconciliations
    task_limits
    work_withdrawals
    decision_jobs
    plan_runs
    plan_checks
    plan_steps
    goal_watches
    goal_event_sources
    goal_evaluations
    goal_events
    goal_check_runs
    goal_work
    goal_renewal_policies
    goal_renewals
    observations
    artifacts
    artifact_streams
    result_validations
    selection_cursors
    performance_samples
    retained_contents
    retention_quarantine
    retention_bindings
    retention_policy
    deletion_reports
    retention_health
    worker_result_retention
    retention_removals
    delivery_tombstones
    configuration_retention
    configuration_claims
    event_source_retention
    network_configuration_retention
    network_configuration_commands
    configuration_recipients
""".split()


def test_restore_reader_accepts_only_explicitly_paired_catalogues() -> None:
    """Actual parsed DTOs survive old/new catalogues; unsupported pairs grant nothing."""
    authority = "00000000-0000-4000-8000-000000000001"
    first = datetime.now(UTC).replace(microsecond=0)
    expires = first + timedelta(minutes=5)
    empty_bindings = hashlib.sha256(b"[]").hexdigest()
    build = "0.1.0+sha256:" + "1" * 64
    instance = {
        "singleton": True,
        "instance_id": authority,
        "kind": "agent",
        "owner_id": "00000000-0000-4000-8000-000000000002",
        "network_id": "00000000-0000-4000-8000-000000000003",
    }

    def archive(
        schema: str, table_set: str
    ) -> tuple[QuarantineArchiveMetadata, bytes, dict[str, Any]]:
        header: dict[str, Any] = {
            "authorityRef": {"kind": "agent", "id": authority},
            "schemaRevision": schema,
            "buildVersion": build,
            "lockSha256": "2" * 64,
            "tableSetVersion": table_set,
            "createdAt": first.isoformat().replace("+00:00", "Z"),
            "deleteBy": expires.isoformat().replace("+00:00", "Z"),
            "configurationBindingsSha256": empty_bindings,
            "configurationCoverage": "owner-local-only",
            "sourceTables": sorted(
                [
                    *("control." + name for name in _V33_CONTROL_FAMILIES),
                    *(
                        ("control.restored_holds",)
                        if schema[:4] in {"0105", "0106", "0107"}
                        else ()
                    ),
                    *(("control.administrator_changes",) if schema[:4] == "0107" else ()),
                    "payload.definition_bodies",
                ]
            ),
        }
        frames: list[dict[str, Any]] = [
            {"table": "__header__", "row": header},
            {"table": "instance", "row": instance},
        ]
        stream = b"".join(rfc8785.dumps(frame) + b"\n" for frame in frames)
        metadata = QuarantineArchiveMetadata(
            backup_id=UUID("00000000-0000-4000-8000-000000000004"),
            authority_kind="agent",
            authority_id=authority,
            created_at=first,
            delete_by=expires,
            schema_revision=schema,
            table_set_version=table_set,
            build_version=build,
            control_content_sha256=hashlib.sha256(stream).hexdigest(),
            ciphertext_sha256=hashlib.sha256(b"opaque authenticated cipher fixture").hexdigest(),
            configuration_bindings_sha256=empty_bindings,
            configuration_binding_count=0,
        )
        return metadata, stream, header

    for schema, table_set in (
        ("0033_network_backup_view", "agent-control-v33"),
        ("0034_recovery_capture", "agent-control-v34"),
        ("0035_recovery_revocation", "agent-control-v35"),
        ("0036_recovery_deletion", "agent-control-v36"),
        ("0037_recovery_collection", "agent-control-v37"),
        ("0038_recovery_accounting", "agent-control-v38"),
        ("0039_recovery_retention_floor", "agent-control-v39"),
        ("0040_recovery_allocation_closure", "agent-control-v40"),
        ("0041_recovery_allocation_claim", "agent-control-v41"),
        ("0042_recovery_derived_collection", "agent-control-v42"),
        ("0043_recovery_file_collection", "agent-control-v43"),
        ("0044_recovery_allocation_observe", "agent-control-v44"),
        ("0045_recovery_action_claim", "agent-control-v45"),
        ("0046_recovery_approved_action", "agent-control-v46"),
        ("0047_recovery_action_observe", "agent-control-v47"),
        ("0048_recovery_membership", "agent-control-v48"),
        ("0049_recovery_allocation_task", "agent-control-v49"),
        ("0050_recovery_work_accept", "agent-control-v50"),
        ("0051_recovery_approved_work", "agent-control-v51"),
        ("0052_recovery_worker_launch", "agent-control-v52"),
        ("0053_recovery_worker_session", "agent-control-v53"),
        ("0054_recovery_worker_stop", "agent-control-v54"),
        ("0055_recovery_worker_return", "agent-control-v55"),
        ("0056_recovery_worker_reconcile", "agent-control-v56"),
        ("0057_recovery_worker_checkpoint", "agent-control-v57"),
        ("0058_recovery_checkpoint_removal", "agent-control-v58"),
        ("0059_recovery_task_derivation", "agent-control-v59"),
        ("0060_recovery_consent", "agent-control-v60"),
        ("0061_recovery_file_staging", "agent-control-v61"),
        ("0062_recovery_file_floor", "agent-control-v62"),
        ("0063_recovery_received", "agent-control-v63"),
        ("0064_recovery_first_bound", "agent-control-v64"),
        ("0065_recovery_config_export", "agent-control-v65"),
        ("0066_recovery_event_bound", "agent-control-v66"),
        ("0067_recovery_network_bound", "agent-control-v67"),
        ("0068_recovery_record_bound", "agent-control-v68"),
        ("0069_recovery_history_bound", "agent-control-v69"),
        ("0070_recovery_payload_bound", "agent-control-v70"),
        ("0071_recovery_task_input_parent", "agent-control-v71"),
        ("0072_recovery_record_removal", "agent-control-v72"),
        ("0073_recovery_authority", "agent-control-v73"),
        ("0074_accounting_changes", "agent-control-v74"),
        ("0075_proof_replay_quota", "agent-control-v75"),
        ("0076_retention_quota_refunds", "agent-control-v76"),
        ("0077_retention_metadata", "agent-control-v77"),
        ("0078_action_lifecycle", "agent-control-v78"),
        ("0079_child_changes", "agent-control-v79"),
        ("0080_session_changes", "agent-control-v80"),
        ("0081_delivery_changes", "agent-control-v81"),
        ("0082_relay_reclaim", "agent-control-v82"),
        ("0083_delivery_reclaim", "agent-control-v83"),
        ("0085_accounting_reclaim", "agent-control-v85"),
        ("0086_checkpoint_limits", "agent-control-v86"),
        ("0087_goal_reclaim", "agent-control-v87"),
        ("0088_child_reclaim", "agent-control-v88"),
        ("0089_action_reclaim", "agent-control-v89"),
        ("0090_session_reclaim", "agent-control-v90"),
        ("0091_worker_session_reclaim", "agent-control-v91"),
        ("0092_authority_reclaim", "agent-control-v92"),
        ("0093_membership_reclaim", "agent-control-v93"),
        ("0094_allocation_reclaim", "agent-control-v94"),
        ("0095_action_claim_reclaim", "agent-control-v95"),
        ("0096_consent_reclaim", "agent-control-v96"),
        ("0097_content_reclaim", "agent-control-v97"),
        ("0098_finished_job_reclaim", "agent-control-v98"),
        ("0099_acceptance_reclaim", "agent-control-v99"),
        ("0100_closed_item_markers", "agent-control-v100"),
        ("0101_session_markers", "agent-control-v101"),
        ("0102_goal_markers", "agent-control-v102"),
        ("0103_waiting_input_quarantine", "agent-control-v103"),
        ("0104_deletion_coverage", "agent-control-v104"),
        ("0105_restore_gate", "agent-control-v105"),
        ("0106_restored_event_holds", "agent-control-v105"),
        ("0107_administrator_recovery", "agent-control-v107"),
    ):
        metadata, stream, header = archive(schema, table_set)
        reader = ControlRecordReader(metadata)
        records = list(reader.iter_records([stream[:7], stream[7:]]))
        assert records == [("instance", instance)]
        assert reader.header == header
        assert reader.configuration_bodies_unavailable == 0

    for schema, table_set in (
        ("0034_recovery_capture", "agent-control-v33"),
        ("0076_retention_quota_refunds", "agent-control-v75"),
        ("0077_retention_metadata", "agent-control-v76"),
        ("0078_action_lifecycle", "agent-control-v77"),
        ("0079_child_changes", "agent-control-v78"),
        ("0080_session_changes", "agent-control-v79"),
        ("0081_delivery_changes", "agent-control-v80"),
        ("0082_relay_reclaim", "agent-control-v81"),
        ("0083_delivery_reclaim", "agent-control-v82"),
        ("0085_accounting_reclaim", "agent-control-v83"),
        ("0086_checkpoint_limits", "agent-control-v85"),
        ("0087_goal_reclaim", "agent-control-v86"),
        ("0088_child_reclaim", "agent-control-v87"),
        ("0089_action_reclaim", "agent-control-v88"),
        ("0090_session_reclaim", "agent-control-v89"),
        ("0091_worker_session_reclaim", "agent-control-v90"),
        ("0092_authority_reclaim", "agent-control-v91"),
        ("0093_membership_reclaim", "agent-control-v92"),
        ("0094_allocation_reclaim", "agent-control-v93"),
        ("0095_action_claim_reclaim", "agent-control-v94"),
        ("0096_consent_reclaim", "agent-control-v95"),
        ("0097_content_reclaim", "agent-control-v96"),
        ("0098_finished_job_reclaim", "agent-control-v97"),
        ("0099_acceptance_reclaim", "agent-control-v98"),
        ("0100_closed_item_markers", "agent-control-v99"),
        ("0101_session_markers", "agent-control-v100"),
        ("0102_goal_markers", "agent-control-v101"),
        ("0103_waiting_input_quarantine", "agent-control-v102"),
        ("0104_deletion_coverage", "agent-control-v103"),
        ("0105_restore_gate", "agent-control-v104"),
        ("0106_restored_event_holds", "agent-control-v106"),
        ("0107_administrator_recovery", "agent-control-v105"),
        ("9999_unknown_archive", "agent-control-v9999"),
    ):
        metadata, stream, _ = archive(schema, table_set)
        reader = ControlRecordReader(metadata)
        with pytest.raises(ServiceFault, match="^restore_schema_incompatible$"):
            list(reader.iter_records([stream]))
        assert reader.header is None
