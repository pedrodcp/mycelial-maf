"""Stage authenticated control DTOs without installing any executable authority.

The target is a fresh private database containing only quarantine tables. Writer
credentials belong to this explicit operator import; inspection uses a separate
SELECT-only role. No normal service schema, worker, transport or dispatch loop is
created here. Missing independent recovery evidence keeps every scope blocked.
"""

from __future__ import annotations

import hashlib
import os
import stat
import tomllib
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any, Literal, Self
from uuid import UUID, uuid4

import rfc8785
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator
from sqlalchemy import Connection, text
from sqlalchemy.exc import SQLAlchemyError

from mycelial.services.backup_decryption import QuarantineArchive
from mycelial.services.backup_settings import BackupSettings
from mycelial.services.database import create_pool
from mycelial.services.restore_records import (
    SUPPORTED_FAMILIES,
    ControlRecordReader,
    validate_control_record,
)
from mycelial.services.settings import DatabaseSettings, ServiceFault, _read_file
from mycelial.services.wire import decode_body

_UUID = r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
_DIGEST = r"^[0-9a-f]{64}$"
MISSING_EVIDENCE_SCOPES = (
    "deletion",
    "revocation",
    "fencing",
    "accounting",
    "action",
    "child",
    "session",
    "delivery",
)


class RestoreSettings(BaseModel):
    """Accept independently chosen target/key locations, never archive-selected ones."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: Literal[1]
    mode: Literal["quarantine"]
    backup: BackupSettings
    age_binary: str
    identity_file: str
    writer_database: DatabaseSettings
    reader_database: DatabaseSettings
    target_marker_file: str

    @model_validator(mode="after")
    def valid(self) -> Self:
        """Check custody structurally without loading unused inspection credentials."""
        if str(UUID(self.backup.authority_id)) != self.backup.authority_id:
            raise ValueError("invalid_restore_authority")
        archive = Path(self.backup.directory)
        if not archive.is_absolute():
            raise ValueError("invalid_restore_custody")
        writer, reader = self.writer_database, self.reader_database
        if (
            (writer.host, writer.port, writer.name, writer.ca_file)
            != (reader.host, reader.port, reader.name, reader.ca_file)
            or writer.role == reader.role
            or writer.password_file == reader.password_file
        ):
            raise ValueError("invalid_restore_target")
        paths = (
            self.age_binary,
            self.identity_file,
            self.target_marker_file,
            self.backup.trusted_signers_file,
            writer.password_file,
            reader.password_file,
            writer.ca_file,
            reader.ca_file,
        )
        for value in paths:
            path = Path(value)
            if (
                not path.is_absolute()
                or path.is_relative_to(archive)
                or path.resolve().is_relative_to(archive.resolve())
            ):
                raise ValueError("invalid_restore_custody")
        if self.target_marker_file in paths[:2] + paths[3:]:
            raise ValueError("invalid_restore_marker")
        return self


class _Marker(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    version: Literal[1] = 1
    restoreId: str = Field(pattern=_UUID)
    backupId: str = Field(pattern=_UUID)
    targetSha256: str = Field(pattern=_DIGEST)


class _Metadata(BaseModel):
    """Validate stored status without interpreting archived grants as live authority."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)
    restore_id: str = Field(pattern=_UUID)
    backup_id: str = Field(pattern=_UUID)
    authority_kind: Literal["agent", "network", "identity"]
    authority_id: str = Field(pattern=_UUID)
    source_schema_revision: str = Field(min_length=1, max_length=128)
    table_set_version: str = Field(min_length=1, max_length=128)
    source_created_at: datetime
    archive_delete_by: datetime
    imported_records: int = Field(ge=0, le=2097152)
    configuration_bodies_unavailable: int = Field(ge=0, le=65536)
    state: Literal["quarantined"]
    ready: Literal[False]
    dispatch_allowed: Literal[False]
    egress_allowed: Literal[False]


def load_restore_settings(path: Path) -> RestoreSettings:
    """Read a bounded private operator profile without opening its secret references."""
    try:
        settings = RestoreSettings.model_validate(
            tomllib.loads(_read_file(path, 16384, private=True).decode())
        )
        if path.resolve().is_relative_to(Path(settings.backup.directory).resolve()):
            raise ValueError("archive_selected_restore_profile")
        return settings
    except OSError, ValueError, UnicodeError, ValidationError:
        raise ServiceFault("invalid_restore_configuration", 400) from None


def _validated(settings: RestoreSettings) -> RestoreSettings:
    try:
        return RestoreSettings.model_validate(settings.model_dump())
    except OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("invalid_restore_configuration", 400) from None


def _target_digest(settings: RestoreSettings) -> str:
    """Bind inspection to the separately configured database and exact reader role."""
    writer, reader = settings.writer_database, settings.reader_database
    return hashlib.sha256(
        rfc8785.dumps(
            {
                "host": writer.host,
                "port": writer.port,
                "name": writer.name,
                "writerRole": writer.role,
                "readerRole": reader.role,
                "caFile": writer.ca_file,
            }
        )
    ).hexdigest()


@contextmanager
def _new_marker(settings: RestoreSettings, backup_id: UUID) -> Iterator[_Marker]:
    """Own only the exclusive marker inode created by this import attempt."""
    path = Path(settings.target_marker_file)
    directory = descriptor = -1
    created = False
    published = False
    identity: tuple[int, int] | None = None
    try:
        directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        info = os.fstat(directory)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
            raise ServiceFault("unsafe_restore_marker", 400)
        try:
            descriptor = os.open(
                path.name,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=directory,
            )
        except FileExistsError:
            raise ServiceFault("restore_target_exists", 409) from None
        created = True
        info = os.fstat(descriptor)
        identity = (info.st_dev, info.st_ino)
        marker = _Marker(
            restoreId=str(uuid4()), backupId=str(backup_id), targetSha256=_target_digest(settings)
        )
        content = marker.model_dump_json().encode()
        with os.fdopen(descriptor, "wb", closefd=False) as destination:
            destination.write(content)
            destination.flush()
            os.fsync(descriptor)
        os.fsync(directory)
        # Once published, this intent survives an interrupted or ambiguous SQL
        # commit. Missing target rows are not evidence that an import rolled back.
        published = True
        yield marker
    finally:
        if created and not published and directory >= 0:
            try:
                current = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
                if (current.st_dev, current.st_ino) == identity:
                    os.unlink(path.name, dir_fd=directory)
                    os.fsync(directory)
            except FileNotFoundError:
                pass
        if descriptor >= 0:
            os.close(descriptor)
        if directory >= 0:
            os.close(directory)


def _role(connection: Connection, expected: DatabaseSettings, *, owner: bool) -> None:
    """Reject privilege-bearing or substituted roles on both database entry points."""
    row = (
        connection.execute(
            text(
                "SELECT current_database() AS database,current_user AS role,r.rolsuper,"
                "r.rolcreatedb,r.rolcreaterole,r.rolinherit,r.rolreplication,r.rolbypassrls,"
                "EXISTS(SELECT 1 FROM pg_auth_members m WHERE m.member=r.oid) "
                "AS has_memberships,"
                "pg_get_userbyid(d.datdba) AS owner FROM pg_roles r CROSS JOIN pg_database d "
                "WHERE r.rolname=current_user AND d.datname=current_database()"
            )
        )
        .mappings()
        .one()
    )
    if (
        row["database"] != expected.name
        or row["role"] != expected.role
        or any(
            row[key]
            for key in (
                "rolsuper",
                "rolcreatedb",
                "rolcreaterole",
                "rolinherit",
                "rolreplication",
                "rolbypassrls",
                "has_memberships",
            )
        )
        or (row["owner"] == expected.role) != owner
    ):
        raise ServiceFault("unsafe_restore_database_role", 403)


def _fresh_target(connection: Connection, settings: RestoreSettings) -> None:
    _role(connection, settings.writer_database, owner=True)
    occupied = connection.execute(
        text(
            "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE left(nspname,3)<>'pg_' "
            "AND nspname NOT IN ('public','information_schema')) OR EXISTS("
            "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace "
            "WHERE n.nspname='public')"
        )
    ).scalar_one()
    inherited = connection.execute(
        text("SELECT pg_has_role(:reader,:writer,'MEMBER')"),
        {"reader": settings.reader_database.role, "writer": settings.writer_database.role},
    ).scalar_one()
    reader_safe = connection.execute(
        text(
            "SELECT rolcanlogin AND NOT(rolsuper OR rolcreatedb OR rolcreaterole OR rolinherit "
            "OR rolreplication OR rolbypassrls) AND NOT EXISTS("
            "SELECT 1 FROM pg_auth_members m WHERE m.member=r.oid) "
            "FROM pg_roles r WHERE rolname=:reader"
        ),
        {"reader": settings.reader_database.role},
    ).scalar_one_or_none()
    if reader_safe is not True:
        raise ServiceFault("unsafe_restore_database_role", 403)
    if occupied or inherited:
        raise ServiceFault("restore_target_not_empty", 409)


def _create_target(connection: Connection, reader_role: str) -> None:
    """Create only passive quarantine storage; no ordinary runtime schema exists."""
    connection.execute(text("CREATE SCHEMA quarantine"))
    connection.execute(text("REVOKE ALL ON SCHEMA quarantine FROM PUBLIC"))
    connection.execute(
        text("""
        CREATE TABLE quarantine.metadata (
            singleton boolean PRIMARY KEY CHECK(singleton),
            restore_id uuid NOT NULL UNIQUE, backup_id uuid NOT NULL,
            authority_kind text NOT NULL, authority_id uuid NOT NULL,
            source_schema_revision text NOT NULL, table_set_version text NOT NULL,
            source_created_at timestamptz NOT NULL, archive_delete_by timestamptz NOT NULL,
            imported_records bigint NOT NULL CHECK(imported_records BETWEEN 0 AND 2097152),
            configuration_bodies_unavailable bigint NOT NULL
                CHECK(configuration_bodies_unavailable BETWEEN 0 AND 65536),
            state text NOT NULL CHECK(state='quarantined'),
            ready boolean NOT NULL CHECK(NOT ready),
            dispatch_allowed boolean NOT NULL CHECK(NOT dispatch_allowed),
            egress_allowed boolean NOT NULL CHECK(NOT egress_allowed)
        )
    """)
    )
    connection.execute(
        text("""
        CREATE TABLE quarantine.control_records (
            restore_id uuid NOT NULL REFERENCES quarantine.metadata(restore_id),
            ordinal bigint NOT NULL CHECK(ordinal BETWEEN 1 AND 2097152),
            family text NOT NULL, record jsonb NOT NULL CHECK(jsonb_typeof(record)='object'),
            PRIMARY KEY(restore_id,ordinal)
        )
    """)
    )
    connection.execute(
        text(
            "CREATE INDEX quarantine_record_family "
            "ON quarantine.control_records(restore_id,family,ordinal)"
        )
    )
    quoted = connection.dialect.identifier_preparer.quote(reader_role)
    # The reader is independently supplied by the protected operator profile;
    # dialect identifier quoting prevents its name from becoming SQL syntax.
    connection.exec_driver_sql(f"GRANT USAGE ON SCHEMA quarantine TO {quoted}")  # noqa: S608
    connection.exec_driver_sql(  # noqa: S608
        f"GRANT SELECT ON quarantine.metadata,quarantine.control_records TO {quoted}"
    )


def _metadata(connection: Connection) -> _Metadata:
    row = (
        connection.execute(
            text(
                "SELECT restore_id::text,backup_id::text,authority_kind,authority_id::text,"
                "source_schema_revision,table_set_version,source_created_at,archive_delete_by,"
                "imported_records,configuration_bodies_unavailable,state,ready,dispatch_allowed,"
                "egress_allowed FROM quarantine.metadata WHERE singleton"
            )
        )
        .mappings()
        .one()
    )
    return _Metadata.model_validate(dict(row))


def _report(metadata: _Metadata) -> dict[str, Any]:
    return {
        "restoreId": metadata.restore_id,
        "backupId": metadata.backup_id,
        "authorityRef": {"kind": metadata.authority_kind, "id": metadata.authority_id},
        "state": metadata.state,
        "ready": False,
        "dispatchAllowed": False,
        "egressAllowed": False,
        "importedRecords": metadata.imported_records,
        "configurationBodiesUnavailable": metadata.configuration_bodies_unavailable,
        "payloadsUnavailable": True,
        "missingEvidenceScopes": list(MISSING_EVIDENCE_SCOPES),
    }


@contextmanager
def open_restore_target(
    settings: RestoreSettings, *, write: bool = False
) -> Iterator[tuple[Connection, _Metadata]]:
    """Open only the marker-bound passive target for protected recovery adapters.

    A writer is the separately provisioned quarantine owner, never an ordinary
    service identity. This context grants no service authority or background work.
    External custody calls must happen after leaving its transaction.
    """
    settings = _validated(settings)
    marker = _Marker.model_validate(
        decode_body(_read_file(Path(settings.target_marker_file), 16384, private=True))
    )
    if marker.targetSha256 != _target_digest(settings):
        raise ServiceFault("restore_target_mismatch", 403)
    database = settings.writer_database if write else settings.reader_database
    engine = create_pool(database, 1, control=False)
    try:
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL search_path=pg_catalog"))
            _role(connection, database, owner=write)
            metadata = _metadata(connection)
            if (
                metadata.restore_id != marker.restoreId
                or metadata.backup_id != marker.backupId
                or (metadata.authority_kind, metadata.authority_id)
                != (settings.backup.authority_kind, settings.backup.authority_id)
                or connection.execute(
                    text(
                        "SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname IN "
                        "('control','payload'))"
                    )
                ).scalar_one()
            ):
                raise ServiceFault("restore_target_mismatch", 403)
            yield connection, metadata
    finally:
        engine.dispose()


def restore_backup(settings: RestoreSettings, backup_id: UUID) -> dict[str, Any]:
    """Import only authenticated safe control; commit after complete stream verification."""
    settings = _validated(settings)
    # Quarantine authentication needs independent signer trust, not a surviving
    # source DB, publisher profile or content-use credential. Body frames remain
    # unavailable regardless of their archived permission.
    archive_settings = settings.backup.model_copy(
        update={
            "configuration_database": None,
            "configuration_retention_seconds": None,
            "network_backup_profile": None,
        }
    )
    engine = None
    try:
        with _new_marker(settings, backup_id) as marker:
            engine = create_pool(settings.writer_database, 1, control=False)
            with engine.begin() as connection:
                connection.execute(text("SET LOCAL search_path=pg_catalog"))
                _fresh_target(connection, settings)
                # This context must exit successfully BEFORE SQL commits: age
                # completion and both signed digests authenticate the staged rows.
                with QuarantineArchive(
                    archive_settings,
                    backup_id,
                    age_binary=Path(settings.age_binary),
                    identity_file=Path(settings.identity_file),
                ) as archive:
                    reader = ControlRecordReader(archive.metadata)
                    _create_target(connection, settings.reader_database.role)
                    metadata = archive.metadata
                    connection.execute(
                        text("""
                        INSERT INTO quarantine.metadata VALUES
                        (true,CAST(:restore AS uuid),CAST(:backup AS uuid),
                         :kind,CAST(:authority AS uuid),
                         :schema,:tables,:created,:expires,0,0,'quarantined',false,false,false)
                    """),
                        {
                            "restore": marker.restoreId,
                            "backup": str(backup_id),
                            "kind": metadata.authority_kind,
                            "authority": metadata.authority_id,
                            "schema": metadata.schema_revision,
                            "tables": metadata.table_set_version,
                            "created": metadata.created_at,
                            "expires": metadata.delete_by,
                        },
                    )
                    count = 0
                    for family, record in reader.iter_records(archive.iter_chunks()):
                        count += 1
                        connection.execute(
                            text("""
                            INSERT INTO quarantine.control_records VALUES
                            (CAST(:restore AS uuid),:ordinal,:family,CAST(:record AS jsonb))
                        """),
                            {
                                "restore": marker.restoreId,
                                "ordinal": count,
                                "family": family,
                                "record": rfc8785.dumps(record).decode(),
                            },
                        )
                    connection.execute(
                        text("""
                        UPDATE quarantine.metadata SET imported_records=:count,
                            configuration_bodies_unavailable=:unavailable WHERE singleton
                    """),
                        {"count": count, "unavailable": reader.configuration_bodies_unavailable},
                    )
                result = _report(_metadata(connection))
            return result
    except SQLAlchemyError, OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("restore_quarantine_failed") from None
    finally:
        if engine is not None:
            engine.dispose()


def restore_status(settings: RestoreSettings) -> dict[str, Any]:
    """Recover a committed import report using only the protected reader identity.

    A published marker alone is an intent, never proof of a committed import or
    rollback. Missing or mismatched target metadata therefore fails closed. No
    retry, schema creation, authority activation or capacity release happens here.
    """
    settings = _validated(settings)
    engine = None
    try:
        marker = _Marker.model_validate(
            decode_body(_read_file(Path(settings.target_marker_file), 16384, private=True))
        )
        if marker.targetSha256 != _target_digest(settings):
            raise ServiceFault("restore_target_mismatch", 403)
        engine = create_pool(settings.reader_database, 1, control=False)
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL search_path=pg_catalog"))
            _role(connection, settings.reader_database, owner=False)
            metadata = _metadata(connection)
            if (
                metadata.restore_id != marker.restoreId
                or metadata.backup_id != marker.backupId
                or metadata.authority_kind != settings.backup.authority_kind
                or metadata.authority_id != settings.backup.authority_id
            ):
                raise ServiceFault("restore_target_mismatch", 403)
            return _report(metadata)
    except SQLAlchemyError, OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("restore_status_unavailable") from None
    finally:
        if engine is not None:
            engine.dispose()


def inspect_restore(
    settings: RestoreSettings, family: str, *, limit: int = 25, cursor: str | None = None
) -> dict[str, Any]:
    """Inspect bounded safe DTOs with reader credentials only; never resume authority."""
    settings = _validated(settings)
    if family not in SUPPORTED_FAMILIES or type(limit) is not int or not 1 <= limit <= 64:
        raise ServiceFault("invalid_restore_inspection", 400)
    engine = None
    try:
        marker = _Marker.model_validate(
            decode_body(_read_file(Path(settings.target_marker_file), 16384, private=True))
        )
        if marker.targetSha256 != _target_digest(settings):
            raise ServiceFault("restore_target_mismatch", 403)
        after = 0
        if cursor is not None:
            # A cursor is a bounded position, never a SQL identifier or authority.
            if not cursor.isascii() or not cursor.isdecimal() or len(cursor) > 10:
                raise ServiceFault("invalid_restore_cursor", 400)
            after = int(cursor)
            if after > 2097152:
                raise ServiceFault("invalid_restore_cursor", 400)
        engine = create_pool(settings.reader_database, 1, control=False)
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL search_path=pg_catalog"))
            _role(connection, settings.reader_database, owner=False)
            metadata = _metadata(connection)
            if (
                metadata.restore_id != marker.restoreId
                or metadata.backup_id != marker.backupId
                or metadata.authority_kind != settings.backup.authority_kind
                or metadata.authority_id != settings.backup.authority_id
            ):
                raise ServiceFault("restore_target_mismatch", 403)
            records = (
                connection.execute(
                    text("""
                SELECT ordinal,record FROM quarantine.control_records
                WHERE restore_id=CAST(:restore AS uuid) AND family=:family AND ordinal>:after
                ORDER BY ordinal LIMIT :limit
            """),
                    {
                        "restore": marker.restoreId,
                        "family": family,
                        "after": after,
                        "limit": limit + 1,
                    },
                )
                .mappings()
                .all()
            )
            items = [validate_control_record(family, row["record"]) for row in records[:limit]]
            result: dict[str, Any] = {"items": items}
            if len(records) > limit:
                result["nextCursor"] = str(records[limit - 1]["ordinal"])
            if len(rfc8785.dumps(result)) > 1048576:
                raise ServiceFault("restore_inspection_limit")
            return result
    except SQLAlchemyError, OSError, ValueError, TypeError, ValidationError:
        raise ServiceFault("restore_inspection_unavailable") from None
    finally:
        if engine is not None:
            engine.dispose()
