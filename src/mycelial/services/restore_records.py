"""Read bounded, authenticated control DTOs without restoring executable authority.

Rows are tentative until the caller fully consumes the decryptor and commits its
outer staging transaction. Configuration body frames are counted and discarded;
no private body, path or SQL selector becomes a staged control record.
"""

from __future__ import annotations

import hashlib
import json
import re
import time
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import rfc8785

from mycelial.services.backup_decryption import QuarantineArchiveMetadata
from mycelial.services.control_backup_v29 import SCALAR_ENUMS, TIME_COLUMNS
from mycelial.services.control_backup_v107 import TABLES
from mycelial.services.control_values import validate_control_value
from mycelial.services.settings import ServiceFault

MAX_ROW_BYTES = 1048576
MAX_TOTAL_BYTES = 1073741824
MAX_ROWS = 2097152
MAX_SECONDS = 300
MAX_DEPTH = 64
MAX_ARRAY = 128
MAX_BINDINGS = 65536
SUPPORTED_CATALOGS = {
    "0033_network_backup_view": "control-v33",
    "0034_recovery_capture": "control-v34",
    "0035_recovery_revocation": "control-v35",
    "0036_recovery_deletion": "control-v36",
    "0037_recovery_collection": "control-v37",
    "0038_recovery_accounting": "control-v38",
    "0039_recovery_retention_floor": "control-v39",
    "0040_recovery_allocation_closure": "control-v40",
    "0041_recovery_allocation_claim": "control-v41",
    "0042_recovery_derived_collection": "control-v42",
    "0043_recovery_file_collection": "control-v43",
    "0044_recovery_allocation_observe": "control-v44",
    "0045_recovery_action_claim": "control-v45",
    "0046_recovery_approved_action": "control-v46",
    "0047_recovery_action_observe": "control-v47",
    "0048_recovery_membership": "control-v48",
    "0049_recovery_allocation_task": "control-v49",
    "0050_recovery_work_accept": "control-v50",
    "0051_recovery_approved_work": "control-v51",
    "0052_recovery_worker_launch": "control-v52",
    "0053_recovery_worker_session": "control-v53",
    "0054_recovery_worker_stop": "control-v54",
    "0055_recovery_worker_return": "control-v55",
    "0056_recovery_worker_reconcile": "control-v56",
    "0057_recovery_worker_checkpoint": "control-v57",
    "0058_recovery_checkpoint_removal": "control-v58",
    "0059_recovery_task_derivation": "control-v59",
    "0060_recovery_consent": "control-v60",
    "0061_recovery_file_staging": "control-v61",
    "0062_recovery_file_floor": "control-v62",
    "0063_recovery_received": "control-v63",
    "0064_recovery_first_bound": "control-v64",
    "0065_recovery_config_export": "control-v65",
    "0066_recovery_event_bound": "control-v66",
    "0067_recovery_network_bound": "control-v67",
    "0068_recovery_record_bound": "control-v68",
    "0069_recovery_history_bound": "control-v69",
    "0070_recovery_payload_bound": "control-v70",
    "0071_recovery_task_input_parent": "control-v71",
    "0072_recovery_record_removal": "control-v72",
    "0073_recovery_authority": "control-v73",
    "0074_accounting_changes": "control-v74",
    "0075_proof_replay_quota": "control-v75",
    "0076_retention_quota_refunds": "control-v76",
    "0077_retention_metadata": "control-v77",
    "0078_action_lifecycle": "control-v78",
    "0079_child_changes": "control-v79",
    "0080_session_changes": "control-v80",
    "0081_delivery_changes": "control-v81",
    "0082_relay_reclaim": "control-v82",
    "0083_delivery_reclaim": "control-v83",
    "0085_accounting_reclaim": "control-v85",
    "0086_checkpoint_limits": "control-v86",
    "0087_goal_reclaim": "control-v87",
    "0088_child_reclaim": "control-v88",
    "0089_action_reclaim": "control-v89",
    "0090_session_reclaim": "control-v90",
    "0091_worker_session_reclaim": "control-v91",
    "0092_authority_reclaim": "control-v92",
    "0093_membership_reclaim": "control-v93",
    "0094_allocation_reclaim": "control-v94",
    "0095_action_claim_reclaim": "control-v95",
    "0096_consent_reclaim": "control-v96",
    "0097_content_reclaim": "control-v97",
    "0098_finished_job_reclaim": "control-v98",
    "0099_acceptance_reclaim": "control-v99",
    "0100_closed_item_markers": "control-v100",
    "0101_session_markers": "control-v101",
    "0102_goal_markers": "control-v102",
    "0103_waiting_input_quarantine": "control-v103",
    "0104_deletion_coverage": "control-v104",
    "0105_restore_gate": "control-v105",
    # Schema 106 changes one function only, so the table set stays the same.
    "0106_restored_event_holds": "control-v105",
    "0107_administrator_recovery": "control-v107",
}
_METADATA_COLUMNS = (
    "body_id",
    "name",
    "version",
    "sha256",
    "kind",
    "collected_at",
    "original_delete_by",
    "effective_delete_by",
    "configuration_seconds",
    "quarantined",
)
_TABLES = {table.name: table for table in TABLES}
SUPPORTED_FAMILIES = (*_TABLES, "configuration_metadata")
_FIRST_SCHEMA = {"restored_holds": "0105", "administrator_changes": "0107"}


def catalog_families(schema_revision: str) -> tuple[str, ...]:
    """Return the families of one archive or baseline; an older one lacks the later ones."""
    return tuple(
        family
        for family in SUPPORTED_FAMILIES
        if schema_revision[:4] >= _FIRST_SCHEMA.get(family, "0000")
    )


_TIME_COLUMNS = TIME_COLUMNS | {"source_collected_at", "source_original_delete_by", "registered_at"}
_BOOL_COLUMNS = frozenset(
    """
active blocked consumed continuation_open control_retention_allowed enabled input_received occupied
pending_truncated quarantined released reservation_held reserved session_active singleton
""".split()
)
_INT_COLUMNS = frozenset(
    """
active_microseconds attempt attempt_generation attempts base_priority claim_generation cleaned
configuration_seconds conflict_revision control_bytes coordinator_generation
eligible_microseconds failures
generation goal_revision history_seconds inbox input_seconds interval_floor
interval_index interval_seconds
knowledge_seconds logical_bytes origin_revision outbox payload_bytes payload_bytes_reclaimed pending
policy_revision priority_age_seconds priority_ceiling provider_revision receipt_sequence
reserved_bytes
response_status result_seconds return_reserved revision running sequence size_bytes
source_rank used_percent
""".split()
)
_STRING_COLUMNS = frozenset(
    """
capability channel client_id content_class content_role control_origin cursor_key cursor_kind
disposition
external_id issuer kind message_kind name outcome proof_id purpose record_key reference slot
source_id state
step_id subject type_name type_version version
""".split()
)
_DEFINITION_KINDS = (
    "policy",
    "limits",
    "custom_handler",
    "planning_method",
    "goal_type",
    "renewal_policy",
    "capability",
)
_HEADER_FIELDS = {
    "authorityRef",
    "schemaRevision",
    "buildVersion",
    "lockSha256",
    "tableSetVersion",
    "createdAt",
    "deleteBy",
    "configurationBindingsSha256",
    "configurationCoverage",
    "sourceTables",
}


def _invalid() -> ServiceFault:
    return ServiceFault("invalid_restore_records", 400)


def _date(value: Any, *, sentinel: bool = False) -> datetime | None:
    if sentinel and value in ("infinity", "-infinity"):
        return None
    if not isinstance(value, str) or len(value) > 40:
        raise _invalid()
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise _invalid() from None
    if parsed.utcoffset() != timedelta(0):
        raise _invalid()
    return parsed


def _profile(value: Any, profile: Any, depth: int = 0) -> None:
    """Apply the same frozen control boundary as signed source snapshots."""
    try:
        validate_control_value(value, profile, depth)
    except ValueError:
        raise _invalid() from None


def _scalar_profile(family: str, column: str) -> Any:
    if (family, column) in SCALAR_ENUMS:
        return SCALAR_ENUMS[family, column]
    if column in _TIME_COLUMNS:
        return "time"
    if column in {"source_ids", "content_ids"}:
        return ["uuid"]
    if column == "scopes":
        return ["identity"]
    if family == "retention_health" and column == "quarantined":
        return "int"
    if column in {"cursor_kind", "cursor_key"}:
        return "cursor"
    if column in _BOOL_COLUMNS:
        return "bool"
    if column in _INT_COLUMNS:
        return "int"
    if column.endswith("sha256") or column in {"bucket", "lineage", "policy_digest"}:
        return "digest"
    if column == "event_id" and family == "membership_events":
        return "identity"
    if column in _STRING_COLUMNS or column == "key_thumbprint":
        return "identity"
    if column.endswith("_id") or column in {"last_provider", "holder", "claim", "token"}:
        return "uuid"
    raise _invalid()


def _bounds(row: dict[str, Any], *, network: bool = False) -> None:
    fields = ("collected_at", "original_delete_by", "effective_delete_by")
    if all(row.get(field) is None for field in fields):
        return
    if any(row.get(field) is None for field in fields):
        raise _invalid()
    collected, original, effective = (_date(row[field]) for field in fields)
    if collected is None or original is None or effective is None:
        raise _invalid()
    if not collected < original or effective > original:
        raise _invalid()
    if network:
        first = _date(row.get("source_collected_at"))
        source_original = _date(row.get("source_original_delete_by"))
        if first is None or source_original is None or not first < effective <= source_original:
            raise _invalid()
    elif effective <= collected:
        raise _invalid()


def validate_control_record(family: str, row: Any) -> dict[str, Any]:
    """Validate one safe DTO for import or reader-only inspection; never return raw bodies."""
    if not isinstance(row, dict) or family not in SUPPORTED_FAMILIES:
        raise _invalid()
    columns: tuple[str, ...]
    profiles: dict[str, Any]
    if family == "configuration_metadata":
        columns, profiles = _METADATA_COLUMNS, {}
    else:
        table = _TABLES[family]
        columns, profiles = table.columns, dict(table.json_fields)
    if set(row) != set(columns):
        raise _invalid()
    for column, value in row.items():
        profile = profiles[column] if column in profiles else _scalar_profile(family, column)
        if column in _TIME_COLUMNS and value is not None:
            _date(value, sentinel=family != "configuration_metadata")
        else:
            _profile(value, profile)
    if family in {"configuration_metadata", "configuration_retention", "event_source_retention"}:
        _bounds(row)
    elif family == "network_configuration_retention":
        _bounds(row, network=True)
    return dict(row)


def _object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, child in pairs:
        if key in value:
            raise _invalid()
        value[key] = child
    return value


def _frame(raw: bytes) -> dict[str, Any]:
    # Bound nesting before json.loads can recurse into attacker-controlled input.
    depth, quoted, escaped = 0, False, False
    for byte in raw:
        if quoted:
            if escaped:
                escaped = False
            elif byte == 92:
                escaped = True
            elif byte == 34:
                quoted = False
        elif byte == 34:
            quoted = True
        elif byte in (91, 123):
            depth += 1
            if depth > MAX_DEPTH:
                raise _invalid()
        elif byte in (93, 125):
            depth -= 1
    try:
        value = json.loads(
            raw,
            object_pairs_hook=_object,
            parse_constant=lambda _: (_ for _ in ()).throw(_invalid()),
        )
        if not isinstance(value, dict) or set(value) != {"table", "row"}:
            raise _invalid()
        if rfc8785.dumps(value) != raw:
            raise _invalid()
    except ValueError, UnicodeError, RecursionError, OverflowError:
        raise _invalid() from None
    return value


class ControlRecordReader:
    """Consume a supported transcript once; complete decryption remains the caller's barrier."""

    def __init__(self, metadata: QuarantineArchiveMetadata) -> None:
        """Accept only metadata authenticated by the separate held-descriptor decryptor."""
        self.metadata = metadata
        self.header: dict[str, Any] | None = None
        self.configuration_bodies_unavailable = 0
        self._started = False
        self._instance_count = 0
        self._last_family = -1
        self._seen: set[bytes] = set()
        self._body_ids: set[str] = set()

    def _header(self, row: Any) -> None:
        metadata = self.metadata
        fields = _HEADER_FIELDS | ({"backupId"} if metadata.authority_kind == "network" else set())
        if not isinstance(row, dict) or set(row) != fields:
            raise _invalid()
        if metadata.schema_revision not in SUPPORTED_CATALOGS or metadata.authority_kind not in {
            "agent",
            "network",
        }:
            raise ServiceFault("restore_schema_incompatible", 400)
        if metadata.table_set_version != (
            f"{metadata.authority_kind}-{SUPPORTED_CATALOGS[metadata.schema_revision]}"
        ):
            raise ServiceFault("restore_schema_incompatible", 400)
        expected = {
            "authorityRef": {"kind": metadata.authority_kind, "id": metadata.authority_id},
            "schemaRevision": metadata.schema_revision,
            "buildVersion": metadata.build_version,
            "tableSetVersion": metadata.table_set_version,
            "configurationBindingsSha256": metadata.configuration_bindings_sha256,
            "configurationCoverage": "network-owner-authorized"
            if metadata.authority_kind == "network"
            else "owner-local-only",
        }
        if any(row.get(key) != value for key, value in expected.items()):
            raise _invalid()
        if (
            _date(row["createdAt"]) != metadata.created_at
            or _date(row["deleteBy"]) != metadata.delete_by
            or not metadata.created_at
            < metadata.delete_by
            <= metadata.created_at + timedelta(days=7)
        ):
            raise _invalid()
        _profile(row["lockSha256"], "digest")
        if not isinstance(row["buildVersion"], str) or not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9._+\-]{0,430}\+sha256:[0-9a-f]{64}", row["buildVersion"]
        ):
            raise _invalid()
        sources = sorted(
            [
                *(
                    "control." + family
                    for family in catalog_families(metadata.schema_revision)
                    if family in _TABLES
                ),
                "payload.capability_bodies"
                if metadata.authority_kind == "network"
                else "payload.definition_bodies",
            ]
        )
        if row["sourceTables"] != sources:
            raise _invalid()
        if metadata.authority_kind == "network" and row["backupId"] != str(metadata.backup_id):
            raise _invalid()
        self.header = dict(row)

    def _body(self, family: str, row: Any) -> None:
        if not isinstance(row, dict):
            raise _invalid()
        common = {
            "body_id",
            "name",
            "version",
            "sha256",
            "kind",
            "collected_at",
            "original_delete_by",
            "delete_by",
        }
        kinds: tuple[str, ...]
        if family == "configuration_bodies":
            fields = common | {"body"}
            kinds = _DEFINITION_KINDS
        elif family == "event_source_bodies":
            fields = common | {
                "principal_id",
                "source_id",
                "type_name",
                "type_version",
                "payload_schema",
            }
            kinds = ("event_source",)
        else:
            fields = common | {
                "agent_id",
                "body",
                "source_owner_id",
                "recipient_principal_id",
                "publisher_principal_id",
                "source_collected_at",
                "source_original_delete_by",
                "effective_delete_by",
            }
            kinds = ("capability",)
        if set(row) != fields or row["kind"] not in kinds:
            raise _invalid()
        allowed = (
            {"network_configuration_bodies"}
            if self.metadata.authority_kind == "network"
            else {"configuration_bodies", "event_source_bodies"}
        )
        if family not in allowed:
            raise _invalid()
        for key, value in row.items():
            if key not in {"body", "payload_schema"}:
                _profile(value, _scalar_profile(family, key))
        if not isinstance(row.get("body", row.get("payload_schema")), dict):
            raise _invalid()
        identifier = row["body_id"]
        if not isinstance(identifier, str) or identifier in self._body_ids:
            raise _invalid()
        self._body_ids.add(identifier)
        self.configuration_bodies_unavailable += 1
        if self.configuration_bodies_unavailable > MAX_BINDINGS:
            raise ServiceFault("restore_record_limit", 400)

    def iter_records(self, chunks: Iterable[bytes]) -> Iterator[tuple[str, dict[str, Any]]]:
        """Yield safe records only; errors at exhaustion must roll back every staged row."""
        if self._started:
            raise ServiceFault("restore_reader_consumed", 400)
        self._started = True
        started, total, count = time.monotonic(), 0, 0
        buffered = bytearray()
        body_phase = False
        content_digest = hashlib.sha256()
        for chunk in chunks:
            if not isinstance(chunk, bytes) or len(chunk) > MAX_ROW_BYTES:
                raise _invalid()
            total += len(chunk)
            if total > MAX_TOTAL_BYTES or time.monotonic() - started > MAX_SECONDS:
                raise ServiceFault("restore_record_limit", 400)
            if datetime.now(UTC) >= self.metadata.delete_by:
                raise ServiceFault("backup_expired", 410)
            content_digest.update(chunk)
            buffered.extend(chunk)
            while (newline := buffered.find(b"\n")) >= 0:
                if newline + 1 > MAX_ROW_BYTES:
                    raise ServiceFault("restore_record_limit", 400)
                raw = bytes(buffered[:newline])
                del buffered[: newline + 1]
                count += 1
                if count > MAX_ROWS or not raw or time.monotonic() - started > MAX_SECONDS:
                    raise ServiceFault("restore_record_limit", 400)
                frame = _frame(raw)
                family, row = frame["table"], frame["row"]
                if not isinstance(family, str):
                    raise _invalid()
                if self.header is None:
                    if family != "__header__":
                        raise _invalid()
                    self._header(row)
                    continue
                if family in {
                    "configuration_bodies",
                    "event_source_bodies",
                    "network_configuration_bodies",
                }:
                    body_phase = True
                    self._body(family, row)
                    continue
                if family not in catalog_families(self.metadata.schema_revision) or body_phase:
                    raise _invalid()
                position = SUPPORTED_FAMILIES.index(family)
                if position < self._last_family:
                    raise _invalid()
                self._last_family = position
                safe = validate_control_record(family, row)
                keys = (
                    ("body_id",)
                    if family == "configuration_metadata"
                    else tuple(_TABLES[family].order.split(","))
                )
                identity = [safe[key] for key in keys]
                if any(value is None for value in identity):
                    raise _invalid()
                duplicate = hashlib.sha256(rfc8785.dumps([family, identity])).digest()
                if duplicate in self._seen:
                    raise _invalid()
                self._seen.add(duplicate)
                if family == "instance":
                    self._instance_count += 1
                    if (
                        safe["instance_id"] != self.metadata.authority_id
                        or safe["kind"] != self.metadata.authority_kind
                    ):
                        raise _invalid()
                    if safe["kind"] == "network" and safe["network_id"] != safe["instance_id"]:
                        raise _invalid()
                yield family, safe
            if len(buffered) >= MAX_ROW_BYTES:
                raise ServiceFault("restore_record_limit", 400)
        if (
            buffered
            or self.header is None
            or self._instance_count != 1
            or self.configuration_bodies_unavailable != self.metadata.configuration_binding_count
            or content_digest.hexdigest() != self.metadata.control_content_sha256
        ):
            raise _invalid()
        if datetime.now(UTC) >= self.metadata.delete_by:
            raise ServiceFault("backup_expired", 410)
