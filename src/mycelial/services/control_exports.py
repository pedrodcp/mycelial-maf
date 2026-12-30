"""Stream an explicit control-only DTO through a dedicated read-only database role.

The table set classifies every v33 control family, eligible owner definitions and
finite event-source schemas. Network bodies additionally require the concrete
source client's fresh original-owner backup permission. Private work/value tables
are never granted or queried.
"""

from __future__ import annotations

import hashlib
import math
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from importlib import metadata
from pathlib import Path
from types import TracebackType
from typing import Any
from uuid import UUID

import rfc8785
from sqlalchemy import Connection, Engine, text
from sqlalchemy.engine import Transaction
from sqlalchemy.exc import SQLAlchemyError

import mycelial
from mycelial.policy import definition_reference, verify_definition
from mycelial.services.contracts import validate_record
from mycelial.services.control_backup_v105 import (
    EVENT_BODY_COLUMNS,
    NETWORK_BODY_COLUMNS,
    SOURCE_COLUMNS,
    TABLES,
)
from mycelial.services.database import SCHEMA_REVISION, create_pool
from mycelial.services.event_configuration_retention import event_source_digest
from mycelial.services.network_backup_source import NetworkBackupSource
from mycelial.services.settings import DatabaseSettings, ServiceFault, _read_file
from mycelial.services.signal_events import validate_signal_source

TABLE_SET_VERSION = "control-v105"
MAX_ROWS = 2097152
MAX_BYTES = 1073741824
MAX_ROW_BYTES = 1048576
MAX_BINDING_BYTES = 268435456
MAX_BINDINGS = 65536
MAX_BINDING_ROW_BYTES = 4096
MAX_SECONDS = 300

CONTROL_TABLES = tuple((table.name, ",".join(table.columns), table.order) for table in TABLES) + (
    (
        "configuration_metadata",
        "body_id,name,version,sha256,kind,collected_at,original_delete_by,"
        "effective_delete_by,configuration_seconds,quarantined",
        "body_id",
    ),
)

_VIEW_COLUMNS = {table: columns.split(",") for table, columns, _ in CONTROL_TABLES} | {
    "retention_capture_metadata": [
        "record_kind",
        "record_id",
        "profile_sha256",
        "trust_sha256",
        "bound_plan",
        "intent_receipt",
        "completion",
        "terminal_receipt",
        "capture_gap",
    ],
    "snapshot_header": [
        "instance_id",
        "kind",
        "owner_id",
        "network_id",
        "configuration_seconds",
        "schema_revision",
        "snapshot_at",
    ],
    "event_source_bodies": list(EVENT_BODY_COLUMNS),
    "network_configuration_bodies": list(NETWORK_BODY_COLUMNS),
    "configuration_bodies": [
        "body_id",
        "name",
        "version",
        "sha256",
        "kind",
        "collected_at",
        "original_delete_by",
        "delete_by",
        "registration",
    ],
}


def control_json_value(value: Any) -> Any:
    """Convert database scalars without serializing arbitrary object representations."""
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(value, list):
        return [control_json_value(item) for item in value]
    if isinstance(value, dict):
        return {key: control_json_value(item) for key, item in value.items()}
    if value is None or type(value) in {str, int, bool}:
        return value
    if type(value) is float and math.isfinite(value):
        return value
    raise ServiceFault("invalid_backup_export_value")


def _build_identity() -> str:
    """Hash installed package source and bundled contracts, independent of the checkout."""
    root = Path(mycelial.__file__).parent
    digest = hashlib.sha256()
    files = sorted([*root.rglob("*.py"), *root.glob("*.json")])
    for path in files:
        digest.update(path.relative_to(root).as_posix().encode() + b"\x00")
        digest.update(hashlib.sha256(path.read_bytes()).digest())
    return metadata.version("mycelial-maf") + "+sha256:" + digest.hexdigest()


def source_schema_matches(connection: Connection) -> bool:
    """Compare every control table and column with the reviewed list of this build."""
    sources = (
        connection.execute(
            text(
                "SELECT c.relname,array_agg(a.attname::text ORDER BY a.attname) AS columns "
                "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                "JOIN pg_attribute a ON a.attrelid=c.oid "
                "AND a.attnum>0 AND NOT a.attisdropped "
                "WHERE n.nspname='control' AND c.relkind IN ('r','p') "
                "AND c.relname<>'alembic_version' GROUP BY c.relname"
            )
        )
        .mappings()
        .all()
    )
    return {source["relname"]: tuple(source["columns"]) for source in sources} == SOURCE_COLUMNS


def validate_control_exporter(connection: Connection) -> dict[str, Any]:
    """Require the frozen safe views and a strictly read-only, non-member exporter role."""
    safe_role = connection.execute(
        text(
            "SELECT NOT r.rolsuper AND NOT r.rolcreatedb AND NOT r.rolcreaterole "
            "AND NOT r.rolreplication AND NOT r.rolbypassrls AND NOT r.rolinherit "
            "AND NOT EXISTS(SELECT 1 FROM pg_auth_members m WHERE m.member=r.oid) "
            "AND NOT has_database_privilege(current_user,current_database(),'CREATE') "
            "AND NOT has_database_privilege(current_user,current_database(),'TEMPORARY') "
            "AND NOT EXISTS(SELECT 1 FROM pg_namespace n WHERE "
            "n.nspname IN ('control','payload','public','backup') "
            "AND has_schema_privilege(current_user,n.oid,'CREATE')) "
            "AND NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n "
            "ON n.oid=c.relnamespace WHERE n.nspname IN ('control','payload') "
            "AND c.relkind IN ('r','p','v','m','f') AND "
            "(has_any_column_privilege(current_user,c.oid,'SELECT') "
            "OR has_table_privilege(current_user,c.oid,"
            "'INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER'))) "
            "FROM pg_roles r WHERE r.rolname=current_user"
        )
    ).scalar_one()
    if safe_role is not True:
        raise ServiceFault("backup_exporter_overprivileged")
    if not source_schema_matches(connection):
        raise ServiceFault("backup_source_schema_incompatible")
    views = (
        connection.execute(
            text(
                "SELECT c.relname,array_agg(a.attname::text ORDER BY a.attnum) AS columns,"
                "coalesce('security_barrier=true'=ANY(c.reloptions),false) AS barrier "
                "FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
                "JOIN pg_attribute a ON a.attrelid=c.oid "
                "AND a.attnum>0 AND NOT a.attisdropped "
                "WHERE n.nspname='backup' GROUP BY c.oid,c.relname,c.reloptions"
            )
        )
        .mappings()
        .all()
    )
    if {view["relname"]: view["columns"] for view in views} != _VIEW_COLUMNS or not all(
        view["barrier"] for view in views
    ):
        raise ServiceFault("backup_export_schema_incompatible")
    row = (
        connection.execute(
            text(
                "SELECT instance_id,kind,owner_id,network_id,configuration_seconds,"
                "schema_revision,snapshot_at FROM backup.snapshot_header"
            )
        )
        .mappings()
        .one()
    )
    if row["schema_revision"] != SCHEMA_REVISION:
        raise ServiceFault("schema_incompatible")
    return dict(row)


class StreamingSnapshot:
    """Own a repeatable-read snapshot with a conservative transaction-start watermark.

    The header's createdAt is a lower bound on the capture point, not completion
    time. Body collection clocks remain independent and may be later than this
    watermark if their records committed before the first MVCC snapshot query.
    """

    def __init__(
        self,
        exporter: DatabaseSettings,
        *,
        configuration_seconds: int | None,
        lock_file: Path,
        network_source: NetworkBackupSource | None = None,
        recovery_journal_profile: Path | None = None,
    ) -> None:
        """Require explicit exporter credentials, configuration policy and protected lock."""
        self.settings = DatabaseSettings.model_validate(exporter.model_dump())
        self.configuration_seconds = configuration_seconds
        self.lock_file = lock_file
        if network_source is not None and type(network_source) is not NetworkBackupSource:
            raise ServiceFault("backup_network_configuration_unavailable")
        if network_source is not None and network_source.exporter != self.settings:
            raise ServiceFault("backup_network_identity_mismatch")
        self.network_source = network_source
        self.recovery_journal_profile = recovery_journal_profile
        self._kind = "agent"
        self._engine: Engine | None = None
        self._connection: Connection | None = None
        self._transaction: Transaction | None = None
        self._header: dict[str, Any] = {}
        self._bindings: list[dict[str, Any]] = []
        self._started = 0.0
        self._deadline: datetime | None = None
        self._streamed = False
        self._complete = False

    @property
    def header(self) -> dict[str, Any]:
        """Return a detached metadata copy rather than mutable stream authority."""
        import copy

        return copy.deepcopy(self._header)

    @property
    def configuration_bindings(self) -> list[dict[str, Any]]:
        """Return a detached index; large streaming callers should use the iterator."""
        import copy

        return copy.deepcopy(self._bindings)

    def iter_configuration_bindings(self) -> Iterator[dict[str, Any]]:
        """Yield detached bounded records without copying the complete index again."""
        import copy

        for binding in self._bindings:
            yield copy.deepcopy(binding)

    def __enter__(self) -> StreamingSnapshot:
        """Open only the classified views, reject stale schemas and policy mismatches."""
        if type(self.configuration_seconds) is not int or self.configuration_seconds < 1:
            raise ServiceFault("configuration_retention_unconfigured")
        lock_digest = hashlib.sha256(
            _read_file(self.lock_file, 4194304, private=False, integrity=True)
        ).hexdigest()
        self._started = time.monotonic()
        try:
            if self.network_source is not None:
                self.network_source.prepare(
                    configuration_seconds=self.configuration_seconds,
                    deadline=self._started + MAX_SECONDS,
                )
            self._engine = create_pool(self.settings, 1, control=False)
            self._connection = self._engine.connect().execution_options(
                isolation_level="REPEATABLE READ"
            )
            self._transaction = self._connection.begin()
            self._connection.execute(text("SET TRANSACTION READ ONLY"))
            self._connection.execute(text("SET LOCAL jit=off"))
            row = validate_control_exporter(self._connection)
            self._kind = row["kind"]
            if row["kind"] == "network":
                if self.network_source is None:
                    raise ServiceFault("backup_network_configuration_unavailable")
                self.network_source.assert_snapshot(self._connection)
            elif row["kind"] != "agent" or self.network_source is not None:
                raise ServiceFault("backup_network_configuration_unavailable")
            if row["configuration_seconds"] is None:
                raise ServiceFault("configuration_retention_unconfigured")
            if self.configuration_seconds < row["configuration_seconds"]:
                raise ServiceFault("configuration_policy_sync_required")
            usage = (
                self._connection.execute(
                    text(
                        "SELECT control_bytes,payload_bytes FROM backup.storage_usage "
                        "WHERE singleton"
                    )
                )
                .mappings()
                .one()
            )
            if not (
                0 <= usage["control_bytes"] <= 134217728
                and 0 <= usage["payload_bytes"] <= 268435456
            ):
                raise ServiceFault("backup_source_quota_invalid")
            self._deadline = row["snapshot_at"] + timedelta(days=7)
            binding_digest = hashlib.sha256(b"[")
            binding_bytes = 2
            for configuration in self._configurations():
                until = configuration["delete_by"]
                self._deadline = min(self._deadline, until)
                binding = dict(
                    bodyId=str(configuration["body_id"]),
                    kind=configuration["kind"],
                    name=configuration["name"],
                    version=configuration["version"],
                    sha256=configuration["sha256"],
                    authorityRef={"kind": row["kind"], "id": str(row["instance_id"])},
                    firstCollectedAt=control_json_value(configuration["collected_at"]),
                    originalCollectedAt=control_json_value(configuration["collected_at"]),
                    originalDeleteBy=control_json_value(configuration["original_delete_by"]),
                    deleteBy=control_json_value(until),
                )
                if self._kind == "network":
                    if self.network_source is None:
                        raise ServiceFault("backup_network_configuration_unavailable")
                    binding.update(control_json_value(self.network_source.binding(configuration)))
                    self._deadline = min(
                        self._deadline, datetime.fromisoformat(binding["deleteBy"])
                    )
                self._bindings.append(binding)
                encoded_binding = rfc8785.dumps(self._bindings[-1])
                separator = b"," if len(self._bindings) > 1 else b""
                binding_bytes += len(separator) + len(encoded_binding)
                if (
                    len(self._bindings) > MAX_BINDINGS
                    or len(encoded_binding) > MAX_BINDING_ROW_BYTES
                    or binding_bytes > MAX_BINDING_BYTES
                ):
                    raise ServiceFault("backup_export_limit")
                binding_digest.update(separator)
                binding_digest.update(encoded_binding)
            binding_digest.update(b"]")
            self._header = dict(
                authorityRef={"kind": row["kind"], "id": str(row["instance_id"])},
                schemaRevision=row["schema_revision"],
                buildVersion=_build_identity(),
                lockSha256=lock_digest,
                tableSetVersion=f"{row['kind']}-{TABLE_SET_VERSION}",
                createdAt=control_json_value(row["snapshot_at"]),
                deleteBy=control_json_value(self._deadline),
                configurationBindingsSha256=binding_digest.hexdigest(),
                configurationCoverage="network-owner-authorized"
                if self._kind == "network"
                else "owner-local-only",
                sourceTables=sorted(
                    [
                        *("control." + table.name for table in TABLES),
                        "payload.capability_bodies"
                        if self._kind == "network"
                        else "payload.definition_bodies",
                    ]
                ),
            )
            if self.network_source is not None:
                intent = self.network_source.intent
                if intent is None:
                    raise ServiceFault("backup_intent_unavailable")
                self._header["backupId"] = intent.backupId
            self._check_live()
            return self
        except SQLAlchemyError:
            self.close()
            raise ServiceFault("backup_export_unavailable") from None
        except BaseException:
            self.close()
            raise

    def _configurations(self) -> Iterator[dict[str, Any]]:
        """Verify the original canonical body digest before any configuration is emitted."""
        if self._connection is None:
            raise ServiceFault("backup_export_not_open")
        if self._kind == "network":
            yield from self._network_configurations()
            return
        rows = self._connection.execution_options(yield_per=64).execute(
            text(
                "SELECT body_id,name,version,sha256,kind,collected_at,original_delete_by,"
                "delete_by,registration FROM backup.configuration_bodies ORDER BY body_id"
            )
        )
        try:
            count = 0
            for row in rows.mappings():
                self._check_duration()
                count += 1
                if count > MAX_ROWS:
                    raise ServiceFault("backup_export_limit")
                result = dict(row)
                from mycelial.services.backup_retention_capture import require_export_capture

                require_export_capture(
                    self._connection,
                    self.recovery_journal_profile,
                    "configuration_body",
                    result["body_id"],
                    content=rfc8785.dumps(result["registration"]),
                )
                registration = verify_definition(
                    result.pop("registration"),
                    {key: result[key] for key in ("name", "version", "sha256")},
                )
                if registration["kind"] != result["kind"]:
                    raise ServiceFault("invalid_backup_configuration_binding")
                result["body"] = registration["body"]
                yield result
        finally:
            rows.close()
        yield from self._event_configurations()

    def _event_configurations(self) -> Iterator[dict[str, Any]]:
        """Verify the distinct finite-source schema profile and authenticated original clock."""
        if self._connection is None:
            raise ServiceFault("backup_export_not_open")
        rows = self._connection.execution_options(yield_per=64).execute(
            text(
                "SELECT body_id,principal_id,source_id,type_name,type_version,payload_schema,"
                "sha256,collected_at,original_delete_by,delete_by "
                "FROM backup.event_source_bodies ORDER BY body_id"
            )
        )
        try:
            count = 0
            for row in rows.mappings():
                self._check_duration()
                count += 1
                if count > MAX_BINDINGS:
                    raise ServiceFault("backup_export_limit")
                result = dict(row)
                from mycelial.services.backup_retention_capture import require_export_capture

                require_export_capture(
                    self._connection,
                    self.recovery_journal_profile,
                    "event_configuration",
                    result["body_id"],
                    content=rfc8785.dumps(result["payload_schema"]),
                )
                schema = result["payload_schema"]
                validate_signal_source(schema)
                digest = event_source_digest(
                    {
                        "principal": result["principal_id"],
                        "source": result["source_id"],
                        "name": result["type_name"],
                        "version": result["type_version"],
                    },
                    schema,
                )
                if digest != result["sha256"]:
                    raise ServiceFault("invalid_backup_configuration_binding")
                result.update(
                    kind="event_source", name=result["type_name"], version=result["type_version"]
                )
                yield result
        finally:
            rows.close()

    def _network_configurations(self) -> Iterator[dict[str, Any]]:
        """Select body bytes only after the exact safe metadata set has owner permission."""
        if self._connection is None or self.network_source is None:
            raise ServiceFault("backup_network_configuration_unavailable")
        self.network_source.assert_snapshot(self._connection)
        rows = self._connection.execution_options(yield_per=64).execute(
            text(
                "SELECT body_id,agent_id,name,version,sha256,body,source_owner_id,"
                "recipient_principal_id,publisher_principal_id,source_collected_at,"
                "source_original_delete_by,collected_at,original_delete_by,effective_delete_by,"
                "delete_by FROM backup.network_configuration_bodies ORDER BY body_id"
            )
        )
        try:
            count = 0
            for row in rows.mappings():
                self._check_duration()
                count += 1
                if count > MAX_BINDINGS:
                    raise ServiceFault("backup_export_limit")
                result = dict(row)
                from mycelial.services.backup_retention_capture import require_export_capture

                require_export_capture(
                    self._connection,
                    self.recovery_journal_profile,
                    "network_configuration",
                    result["body_id"],
                    content=rfc8785.dumps(result["body"]),
                )
                validate_record("CapabilityBody", result["body"])
                expected = {key: result[key] for key in ("name", "version", "sha256")}
                if definition_reference(result["body"]) != expected or result["body"][
                    "providerAgentId"
                ] != str(result["agent_id"]):
                    raise ServiceFault("invalid_backup_configuration_binding")
                result["kind"] = "capability"
                yield result
        finally:
            rows.close()

    def _check_duration(self) -> None:
        if time.monotonic() - self._started >= MAX_SECONDS:
            raise ServiceFault("backup_export_limit")

    def _check_live(self) -> None:
        self._check_duration()
        if self._deadline is None or datetime.now(UTC) >= self._deadline:
            raise ServiceFault("backup_expired", 410)

    def iter_chunks(self) -> Iterator[bytes]:
        """Emit the canonical header first, followed by fixed ordered DTO rows, once."""
        if self._connection is None or self._streamed:
            raise ServiceFault("backup_export_not_open")
        self._streamed = True
        total, count = 0, 0

        def encode(table: str, row: dict[str, Any]) -> bytes:
            nonlocal total, count
            self._check_live()
            chunk = rfc8785.dumps({"table": table, "row": control_json_value(row)}) + b"\n"
            total += len(chunk)
            count += 1
            if len(chunk) > MAX_ROW_BYTES or total > MAX_BYTES or count > MAX_ROWS:
                raise ServiceFault("backup_export_limit")
            return chunk

        try:
            yield encode("__header__", self._header)
            for table, columns, order in CONTROL_TABLES:
                # All interpolated identifiers are private constants, never caller inputs.
                rows = self._connection.execution_options(yield_per=64).execute(
                    text(f"SELECT {columns} FROM backup.{table} ORDER BY {order}")  # noqa: S608
                )
                try:
                    for row in rows.mappings():
                        yield encode(table, dict(row))
                finally:
                    rows.close()
            for configuration in self._configurations():
                table = (
                    "network_configuration_bodies"
                    if self._kind == "network"
                    else "event_source_bodies"
                    if configuration["kind"] == "event_source"
                    else "configuration_bodies"
                )
                yield encode(table, configuration)
            self._complete = True
        except SQLAlchemyError:
            raise ServiceFault("backup_export_unavailable") from None

    def assert_publishable_now(self) -> None:
        """Recheck current configuration bounds outside the completed export snapshot.

        A repeatable-read transaction cannot observe an operator's later committed
        restriction. Once all bytes have been consumed, release that transaction
        and its connection before opening a fresh metadata-only read. This also
        respects the exporter's one-connection limit. Never rewrite the encrypted
        header or update retention metadata to make a stale archive publishable.
        """
        if self._engine is None or not self._complete:
            raise ServiceFault("backup_export_incomplete")
        self._check_live()
        if self._transaction is not None:
            self._transaction.rollback()
            self._transaction = None
        if self._connection is not None:
            self._connection.close()
            self._connection = None
        if self._kind == "network":
            if self.network_source is None or self._deadline is None:
                raise ServiceFault("backup_network_configuration_unavailable")
            # Closing the SQLAlchemy connection returns its socket to this
            # pool. Dispose it before the source opens a different metadata
            # engine, respecting the exporter's single physical connection.
            self._engine.dispose()
            self.network_source.assert_publishable(archive_deadline=self._deadline)
            self._check_live()
            return
        try:
            with self._engine.connect().execution_options(
                isolation_level="READ COMMITTED"
            ) as connection:
                with connection.begin():
                    connection.execute(text("SET TRANSACTION READ ONLY"))
                    current = (
                        connection.execute(
                            text(
                                "SELECT instance_id,kind,configuration_seconds,schema_revision "
                                "FROM backup.snapshot_header"
                            )
                        )
                        .mappings()
                        .one()
                    )
                    if current["schema_revision"] != SCHEMA_REVISION:
                        raise ServiceFault("schema_incompatible")
                    if {"kind": current["kind"], "id": str(current["instance_id"])} != self._header[
                        "authorityRef"
                    ]:
                        raise ServiceFault("backup_authority_mismatch")
                    seconds = current["configuration_seconds"]
                    if type(seconds) is not int or seconds < 1:
                        raise ServiceFault("configuration_retention_unconfigured")
                    if self.configuration_seconds is None or self.configuration_seconds < seconds:
                        raise ServiceFault("configuration_policy_sync_required")
                    wanted = {binding["bodyId"]: binding for binding in self._bindings}
                    found: set[str] = set()
                    rows = connection.execution_options(yield_per=64).execute(
                        text(
                            "SELECT body_id,sha256,collected_at,original_delete_by,"
                            "effective_delete_by,configuration_seconds,quarantined "
                            "FROM backup.configuration_metadata "
                            "ORDER BY body_id"
                        )
                    )
                    try:
                        count = 0
                        for row in rows.mappings():
                            self._check_live()
                            count += 1
                            if count > MAX_ROWS:
                                raise ServiceFault("backup_export_limit")
                            body = str(row["body_id"])
                            if body not in wanted:
                                continue
                            # READ COMMITTED takes a new snapshot for this query.
                            # Its policy can be stricter or unconfigured after
                            # the earlier header read; never reuse that period.
                            row_seconds = row["configuration_seconds"]
                            if type(row_seconds) is not int or row_seconds < 1:
                                raise ServiceFault("configuration_retention_unconfigured")
                            if (
                                self.configuration_seconds is None
                                or self.configuration_seconds < row_seconds
                            ):
                                raise ServiceFault("configuration_policy_sync_required")
                            binding = wanted[body]
                            from mycelial.services.backup_retention_capture import (
                                require_export_capture,
                            )

                            require_export_capture(
                                connection,
                                self.recovery_journal_profile,
                                "event_configuration"
                                if binding["kind"] == "event_source"
                                else "configuration_body",
                                UUID(body),
                            )
                            if (
                                row["quarantined"]
                                or row["sha256"] != binding["sha256"]
                                or control_json_value(row["collected_at"])
                                != binding["firstCollectedAt"]
                                or control_json_value(row["original_delete_by"])
                                != binding["originalDeleteBy"]
                                or not isinstance(row["collected_at"], datetime)
                                or not isinstance(row["original_delete_by"], datetime)
                                or not isinstance(row["effective_delete_by"], datetime)
                            ):
                                raise ServiceFault("backup_configuration_unavailable")
                            bound = min(
                                row["original_delete_by"],
                                row["effective_delete_by"],
                                row["collected_at"] + timedelta(seconds=row_seconds),
                            )
                            if bound <= datetime.now(UTC):
                                raise ServiceFault("backup_expired", 410)
                            if self._deadline is None or bound < self._deadline:
                                raise ServiceFault("backup_configuration_changed")
                            found.add(body)
                    finally:
                        rows.close()
                    if found != set(wanted):
                        raise ServiceFault("backup_configuration_unavailable")
            self._check_live()
        except SQLAlchemyError:
            raise ServiceFault("backup_export_unavailable") from None

    def close(self) -> None:
        """Roll back the read-only snapshot and release its bounded connection."""
        if self._transaction is not None:
            self._transaction.rollback()
            self._transaction = None
        if self._connection is not None:
            self._connection.close()
            self._connection = None
        if self._engine is not None:
            self._engine.dispose()
            self._engine = None

    def __exit__(
        self,
        exception_type: type[BaseException] | None,
        exception: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close without acknowledging or persisting any database mutation."""
        self.close()
