"""Restore authenticated control DTOs into an isolated, non-operational target."""

from __future__ import annotations

import base64
import hashlib
import json
import os
import platform
import secrets
import subprocess
import sys
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
import rfc8785
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from mycelial.policy import definition_reference
from mycelial.services.backup_creation import create_backup
from mycelial.services.backup_crypto import SIGNATURE_DOMAIN, verify_backup
from mycelial.services.control_exports import StreamingSnapshot
from mycelial.services.database import create_pool
from mycelial.services.operator import configure_retention, provision_database
from mycelial.services.settings import ServiceFault
from tests.integration.test_backup_creation_postgres import creation_inputs
from tests.integration.test_policy_postgres import environment, policy
from tools.identity_fixture import write_private

__all__ = ["creation_inputs", "environment"]
pytestmark = [
    pytest.mark.acceptance("A55", "A77", "A82"),
    pytest.mark.skipif(
        os.environ.get("MYCELIAL_RESTORE_INTEGRATION") != "1" or platform.system() != "Linux",
        reason="requires installed PostgreSQL, maintained age and protected restore fixture",
    ),
]


def test_operator_restores_only_safe_control_into_readonly_quarantine(
    creation_inputs: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Real encryption and an empty DB precede the new public restore command."""
    inputs = creation_inputs
    e = inputs["environment"]
    private_value = "excluded-restore-value-" + uuid4().hex
    private_configuration = "unusable-restored-configuration-" + uuid4().hex
    body = policy(e)
    body["rules"][0]["when"]["value"] = private_configuration
    reference = definition_reference(body)
    e.store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    action, claim = uuid4(), uuid4()
    raw_intent = rfc8785.dumps({"parameters": {"private_value": private_value}})
    digest = hashlib.sha256(raw_intent).hexdigest()
    with e.operator.begin() as connection:
        # Synthetic durable control expresses unresolved effects/capacity. It is
        # not a claim that this fixture started a worker or sent a remote action.
        connection.execute(
            text(
                "UPDATE control.work_capacity SET pending=0,running=2,"
                "return_reserved=2 WHERE singleton"
            )
        )
        connection.execute(
            text(
                "INSERT INTO control.broker_actions(action_id,job_id,task_id,operation_id,"
                "generation,action_key_sha256,request_sha256,body_sha256,"
                "claim_id,claimed_at,state) "
                "VALUES(:action,:job,:task,:operation,1,:digest,:digest,:digest,:claim,"
                "clock_timestamp(),'uncertain')"
            ),
            {
                "action": action,
                "job": uuid4(),
                "task": uuid4(),
                "operation": uuid4(),
                "digest": digest,
                "claim": claim,
            },
        )
        connection.execute(
            text(
                "INSERT INTO payload.broker_actions(action_id,body) "
                "VALUES(:action,CAST(:body AS jsonb))"
            ),
            {"action": action, "body": raw_intent.decode()},
        )
        connection.execute(
            text(
                "UPDATE control.storage_usage SET control_bytes=control_bytes+4096,"
                "payload_bytes=payload_bytes+:size WHERE singleton"
            ),
            {"size": len(raw_intent)},
        )
    backup = inputs["settings"].model_copy(
        update={
            "configuration_database": inputs["exporter"],
            "configuration_retention_seconds": e.settings.configuration_retention_seconds,
        }
    )
    with StreamingSnapshot(
        inputs["exporter"],
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=inputs["lock_file"],
    ) as snapshot:
        assert any(
            binding["sha256"] == reference["sha256"] for binding in snapshot.configuration_bindings
        )
        created = create_backup(
            snapshot,
            backup,
            age_binary=inputs["age"],
            recipients=(inputs["recipient"],),
            signing_key_file=inputs["signing_key"],
            signing_key_id="creation-owner-2026",
        )
    backup_id = UUID(created["backupId"])
    plaintext = subprocess.run(
        [
            str(inputs["age"]),
            "-d",
            "-i",
            str(inputs["identity"]),
            str(inputs["directory"] / f"{backup_id}.age"),
        ],
        check=True,
        capture_output=True,
        timeout=30,
    ).stdout
    assert private_value.encode() not in plaintext
    assert private_configuration.encode() in plaintext
    del plaintext

    suffix = "restore_" + uuid4().hex[:12]
    reader_password, writer_password = (
        tmp_path / f"{suffix}.{kind}.password" for kind in ("reader", "writer")
    )
    write_private(reader_password, secrets.token_urlsafe(32))
    write_private(writer_password, secrets.token_urlsafe(32))
    reader = e.settings.database.model_copy(
        update={
            "name": suffix,
            "role": f"reader_{suffix}",
            "password_file": str(reader_password),
        }
    )
    writer = reader.model_copy(
        update={
            "role": f"writer_{suffix}",
            "password_file": str(writer_password),
        }
    )
    # Existing operator provisioning creates roles/DB only: no source migrations,
    # ordinary control schema, runtime loop or implicit trust is installed.
    provision_database(e.fixture.operator_settings(), reader, writer)
    marker = tmp_path / "restore-target.json"
    config = tmp_path / "restore.toml"
    lines = [
        "version = 1",
        'mode = "quarantine"',
        f"age_binary = {json.dumps(str(inputs['age']))}",
        f"identity_file = {json.dumps(str(inputs['identity']))}",
        f"target_marker_file = {json.dumps(str(marker))}",
        "",
        "[backup]",
    ]
    backup_fields = backup.model_dump(exclude_none=True)
    source_database = backup_fields.pop("configuration_database")
    for key, value in backup_fields.items():
        lines.append(f"{key} = {json.dumps(value)}")
    for name, values in (
        ("backup.configuration_database", source_database),
        ("writer_database", writer.model_dump()),
        ("reader_database", reader.model_dump()),
    ):
        lines.extend(["", f"[{name}]"])
        lines.extend(f"{key} = {json.dumps(value)}" for key, value in values.items())
    write_private(config, "\n".join(lines) + "\n")
    with e.operator.begin() as connection:
        configure_retention(
            connection, e.settings.model_copy(update={"configuration_retention_seconds": None})
        )
    try:
        # Normal verification still refuses fresh content use without current
        # policy. Restore must authenticate separately and omit every body frame.
        with pytest.raises(ServiceFault, match="backup_configuration_unavailable"):
            verify_backup(backup, backup_id)
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "mycelial",
                "backup",
                "restore",
                "--quarantine",
                "--config",
                str(config),
                "--backup-id",
                str(backup_id),
            ],
            text=True,
            capture_output=True,
            check=False,
            timeout=60,
        )
        assert result.returncode == 0, result.stderr
        restored = json.loads(result.stdout)
        assert restored["backupId"] == str(backup_id)
        assert restored["authorityRef"] == {"kind": "agent", "id": e.settings.instance_id}
        assert restored["state"] == "quarantined" and not restored["ready"]
        assert not restored["dispatchAllowed"] and not restored["egressAllowed"]
        assert restored["configurationBodiesUnavailable"] >= 1
        assert {
            "deletion",
            "revocation",
            "fencing",
            "accounting",
            "action",
            "child",
            "session",
            "delivery",
        } <= set(restored["missingEvidenceScopes"])
        assert marker.is_file() and marker.stat().st_mode & 0o077 == 0

        hidden_identity = Path(str(inputs["identity"]) + ".unavailable")
        hidden_writer = writer_password.with_suffix(".unavailable")
        Path(inputs["identity"]).rename(hidden_identity)
        writer_password.rename(hidden_writer)
        try:
            # Inspection must never load a writer/decryption credential or fall
            # back to it: only the separately provisioned reader may connect.
            def inspect(family: str, limit: int = 25) -> dict[str, Any]:
                response = subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "mycelial",
                        "backup",
                        "restore-inspect",
                        "--config",
                        str(config),
                        "--family",
                        family,
                        "--limit",
                        str(limit),
                    ],
                    text=True,
                    capture_output=True,
                    check=False,
                    timeout=30,
                )
                assert response.returncode == 0, response.stderr
                return dict(json.loads(response.stdout))

            definitions = inspect("definitions", 1)
            assert len(definitions["items"]) <= 1
            assert any(item["sha256"] == reference["sha256"] for item in definitions["items"])
            capacity = inspect("work_capacity")["items"]
            assert capacity == [
                {
                    "singleton": True,
                    "pending": 0,
                    "running": 2,
                    "return_reserved": 2,
                    "revision": 1,
                }
            ]
            actions = inspect("broker_actions")["items"]
            retained_action = next(item for item in actions if item["action_id"] == str(action))
            assert retained_action["claim_id"] == str(claim)
            assert retained_action["state"] == "uncertain"
            database = create_pool(reader, 1, control=False)
            try:
                with database.begin() as connection:
                    assert (
                        connection.execute(
                            text(
                                "SELECT nspname FROM pg_namespace "
                                "WHERE nspname IN ('control','payload')"
                            )
                        ).all()
                        == []
                    )
                    records = (
                        connection.execute(text("SELECT record FROM quarantine.control_records"))
                        .scalars()
                        .all()
                    )
                    serialized = json.dumps(records, sort_keys=True)
                    assert (
                        private_value not in serialized and private_configuration not in serialized
                    )
                    assert (
                        connection.execute(
                            text(
                                "SELECT has_table_privilege(current_user,"
                                "'quarantine.control_records',"
                                "'INSERT,UPDATE,DELETE')"
                            )
                        ).scalar_one()
                        is False
                    )
                with pytest.raises(DBAPIError) as mutation:
                    with database.begin() as connection:
                        connection.execute(text("DELETE FROM quarantine.control_records"))
                assert getattr(mutation.value.orig, "sqlstate", None) == "42501"
                with pytest.raises(DBAPIError):
                    with database.begin() as connection:
                        connection.execute(text("SELECT body FROM payload.broker_actions"))
            finally:
                database.dispose()
        finally:
            hidden_identity.rename(Path(inputs["identity"]))
            hidden_writer.rename(writer_password)
    finally:
        with e.operator.begin() as connection:
            configure_retention(connection, e.settings)


def test_wrong_signed_plaintext_digest_cannot_commit_quarantine(
    creation_inputs: dict[str, Any],
    tmp_path: Path,
) -> None:
    """A real signed cipher passes archive authentication but fails before SQL commit."""
    inputs = creation_inputs
    e = inputs["environment"]
    private_configuration = "uncommittable-configuration-" + uuid4().hex
    body = policy(e)
    body["rules"][0]["when"]["value"] = private_configuration
    e.store.register(
        e.identity,
        rfc8785.dumps({"commandId": str(uuid4()), "kind": "policy", "body": body}),
    )
    action, claim = uuid4(), uuid4()
    with e.operator.begin() as connection:
        connection.execute(
            text("UPDATE control.work_capacity SET running=2,return_reserved=2 WHERE singleton")
        )
        connection.execute(
            text(
                "INSERT INTO control.broker_actions(action_id,job_id,task_id,operation_id,"
                "generation,action_key_sha256,request_sha256,body_sha256,claim_id,"
                "claimed_at,state) "
                "VALUES(:action,:job,:task,:operation,1,:digest,:digest,:digest,:claim,"
                "clock_timestamp(),'uncertain')"
            ),
            {
                "action": action,
                "job": uuid4(),
                "task": uuid4(),
                "operation": uuid4(),
                "digest": hashlib.sha256(b"uncertain-restore-checksum-fixture").hexdigest(),
                "claim": claim,
            },
        )
        source_capacity = dict(
            connection.execute(text("SELECT * FROM control.work_capacity")).mappings().one()
        )
        source_action = dict(
            connection.execute(
                text("SELECT * FROM control.broker_actions WHERE action_id=:id"), {"id": action}
            )
            .mappings()
            .one()
        )
    backup = inputs["settings"].model_copy(
        update={
            "configuration_database": inputs["exporter"],
            "configuration_retention_seconds": e.settings.configuration_retention_seconds,
        }
    )
    with StreamingSnapshot(
        inputs["exporter"],
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=inputs["lock_file"],
    ) as snapshot:
        created = create_backup(
            snapshot,
            backup,
            age_binary=inputs["age"],
            recipients=(inputs["recipient"],),
            signing_key_file=inputs["signing_key"],
            signing_key_id="creation-owner-2026",
        )
    backup_id = UUID(created["backupId"])
    manifest_path = inputs["directory"] / f"{backup_id}.manifest.json"
    envelope = json.loads(manifest_path.read_bytes())
    ciphertext_digest = hashlib.sha256(
        (inputs["directory"] / f"{backup_id}.age").read_bytes()
    ).hexdigest()
    assert ciphertext_digest == envelope["manifest"]["ciphertextSha256"]
    assert envelope["manifest"]["controlContentSha256"] != "0" * 64
    envelope["manifest"]["controlContentSha256"] = "0" * 64
    signed_manifest = rfc8785.dumps(envelope)
    signer = Ed25519PrivateKey.from_private_bytes(
        base64.b64decode(inputs["signing_key"].read_bytes(), validate=True)
    )
    # Deliberately alter this fixture-owned archive; the normal creation helper
    # correctly refuses to overwrite an existing protected file.
    manifest_path.write_bytes(signed_manifest)
    signature_path = inputs["directory"] / f"{backup_id}.sig"
    signature_path.write_bytes(signer.sign(SIGNATURE_DOMAIN + signed_manifest))
    signature_path.chmod(0o600)
    # The normal verifier authenticates exactly the unchanged encrypted bytes;
    # plaintext validity is necessarily a later, independently enforced boundary.
    verify_backup(backup, backup_id)

    suffix = "restore_bad_" + uuid4().hex[:10]
    reader_password = tmp_path / "bad-reader.password"
    writer_password = tmp_path / "bad-writer.password"
    write_private(reader_password, secrets.token_urlsafe(32))
    write_private(writer_password, secrets.token_urlsafe(32))
    reader = e.settings.database.model_copy(
        update={"name": suffix, "role": f"reader_{suffix}", "password_file": str(reader_password)}
    )
    writer = reader.model_copy(
        update={"role": f"writer_{suffix}", "password_file": str(writer_password)}
    )
    provision_database(e.fixture.operator_settings(), reader, writer)
    marker = tmp_path / "failed-restore-target.json"
    config = tmp_path / "failed-restore.toml"
    lines = [
        "version = 1",
        'mode = "quarantine"',
        f"age_binary = {json.dumps(str(inputs['age']))}",
        f"identity_file = {json.dumps(str(inputs['identity']))}",
        f"target_marker_file = {json.dumps(str(marker))}",
        "",
        "[backup]",
    ]
    backup_fields = backup.model_dump(exclude_none=True)
    source_database = backup_fields.pop("configuration_database")
    lines.extend(f"{key} = {json.dumps(value)}" for key, value in backup_fields.items())
    for name, values in (
        ("backup.configuration_database", source_database),
        ("writer_database", writer.model_dump()),
        ("reader_database", reader.model_dump()),
    ):
        lines.extend(["", f"[{name}]"])
        lines.extend(f"{key} = {json.dumps(value)}" for key, value in values.items())
    write_private(config, "\n".join(lines) + "\n")
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "mycelial",
            "backup",
            "restore",
            "--quarantine",
            "--config",
            str(config),
            "--backup-id",
            str(backup_id),
        ],
        text=True,
        capture_output=True,
        check=False,
        timeout=60,
    )
    assert result.returncode != 0
    assert result.stdout == ""
    assert result.stderr in {
        "Backup operation failed: invalid_restore_records.\n",
        "Backup operation failed: restore_plaintext_mismatch.\n",
    }
    assert private_configuration not in result.stderr
    # A protected failed-attempt marker may remain. Its absence/presence is not
    # interpreted as evidence of commit, rollback, nonexecution, or replay safety.
    target = create_pool(writer, 1, control=False)
    try:
        with target.begin() as connection:
            assert (
                connection.execute(
                    text(
                        "SELECT nspname FROM pg_namespace WHERE nspname IN "
                        "('quarantine','control','payload')"
                    )
                ).all()
                == []
            )
    finally:
        target.dispose()
    with e.operator.begin() as connection:
        assert (
            dict(connection.execute(text("SELECT * FROM control.work_capacity")).mappings().one())
            == source_capacity
        )
        assert (
            dict(
                connection.execute(
                    text("SELECT * FROM control.broker_actions WHERE action_id=:id"), {"id": action}
                )
                .mappings()
                .one()
            )
            == source_action
        )


def test_lost_restore_reply_is_recovered_by_reader_only_status(
    creation_inputs: dict[str, Any],
    tmp_path: Path,
) -> None:
    """A new CLI process reads committed quarantine state without restore secrets."""
    inputs = creation_inputs
    e = inputs["environment"]
    action, claim = uuid4(), uuid4()
    with e.operator.begin() as connection:
        connection.execute(
            text(
                "UPDATE control.work_capacity SET pending=0,running=2,return_reserved=2 "
                "WHERE singleton"
            )
        )
        source_capacity = dict(
            connection.execute(text("SELECT * FROM control.work_capacity")).mappings().one()
        )
        connection.execute(
            text(
                "INSERT INTO control.broker_actions(action_id,job_id,task_id,operation_id,"
                "generation,action_key_sha256,request_sha256,body_sha256,claim_id,"
                "claimed_at,state) VALUES(:action,:job,:task,:operation,1,:digest,:digest,"
                ":digest,:claim,clock_timestamp(),'uncertain')"
            ),
            {
                "action": action,
                "job": uuid4(),
                "task": uuid4(),
                "operation": uuid4(),
                "digest": hashlib.sha256(b"lost-restore-reply").hexdigest(),
                "claim": claim,
            },
        )
    backup = inputs["settings"].model_copy(
        update={
            "configuration_database": inputs["exporter"],
            "configuration_retention_seconds": e.settings.configuration_retention_seconds,
        }
    )
    with StreamingSnapshot(
        inputs["exporter"],
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=inputs["lock_file"],
    ) as snapshot:
        created = create_backup(
            snapshot,
            backup,
            age_binary=inputs["age"],
            recipients=(inputs["recipient"],),
            signing_key_file=inputs["signing_key"],
            signing_key_id="creation-owner-2026",
        )
    backup_id = UUID(created["backupId"])
    suffix = "restore_lost_" + uuid4().hex[:10]
    reader_password = tmp_path / "lost-reader.password"
    writer_password = tmp_path / "lost-writer.password"
    write_private(reader_password, secrets.token_urlsafe(32))
    write_private(writer_password, secrets.token_urlsafe(32))
    reader = e.settings.database.model_copy(
        update={"name": suffix, "role": f"reader_{suffix}", "password_file": str(reader_password)}
    )
    writer = reader.model_copy(
        update={"role": f"writer_{suffix}", "password_file": str(writer_password)}
    )
    provision_database(e.fixture.operator_settings(), reader, writer)
    marker = tmp_path / "lost-restore-target.json"
    config = tmp_path / "lost-restore.toml"
    lines = [
        "version = 1",
        'mode = "quarantine"',
        f"age_binary = {json.dumps(str(inputs['age']))}",
        f"identity_file = {json.dumps(str(inputs['identity']))}",
        f"target_marker_file = {json.dumps(str(marker))}",
        "",
        "[backup]",
    ]
    backup_fields = backup.model_dump(exclude_none=True)
    source_database = backup_fields.pop("configuration_database")
    lines.extend(f"{key} = {json.dumps(value)}" for key, value in backup_fields.items())
    for name, values in (
        ("backup.configuration_database", source_database),
        ("writer_database", writer.model_dump()),
        ("reader_database", reader.model_dump()),
    ):
        lines.extend(["", f"[{name}]"])
        lines.extend(f"{key} = {json.dumps(value)}" for key, value in values.items())
    write_private(config, "\n".join(lines) + "\n")
    restored = subprocess.run(
        [
            sys.executable,
            "-m",
            "mycelial",
            "backup",
            "restore",
            "--quarantine",
            "--config",
            str(config),
            "--backup-id",
            str(backup_id),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
        timeout=60,
    )
    assert restored.returncode == 0, restored.stderr
    database = create_pool(reader, 1, control=False)
    try:
        with database.begin() as connection:
            committed = dict(
                connection.execute(
                    text(
                        "SELECT restore_id::text,backup_id::text,imported_records,"
                        "configuration_bodies_unavailable FROM quarantine.metadata WHERE singleton"
                    )
                )
                .mappings()
                .one()
            )
        hidden_archive = inputs["directory"].with_name("backups.unavailable")
        hidden_identity = inputs["identity"].with_name("recipient.unavailable")
        hidden_writer = writer_password.with_suffix(".unavailable")
        inputs["directory"].rename(hidden_archive)
        inputs["identity"].rename(hidden_identity)
        writer_password.rename(hidden_writer)
        try:
            status = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "mycelial",
                    "backup",
                    "restore-status",
                    "--config",
                    str(config),
                ],
                text=True,
                capture_output=True,
                check=False,
                timeout=30,
            )
            assert status.returncode == 0, status.stderr
            report = json.loads(status.stdout)
            assert report == {
                "restoreId": committed["restore_id"],
                "backupId": str(backup_id),
                "authorityRef": {"kind": "agent", "id": e.settings.instance_id},
                "state": "quarantined",
                "ready": False,
                "dispatchAllowed": False,
                "egressAllowed": False,
                "importedRecords": committed["imported_records"],
                "configurationBodiesUnavailable": committed["configuration_bodies_unavailable"],
                "payloadsUnavailable": True,
                "missingEvidenceScopes": [
                    "deletion",
                    "revocation",
                    "fencing",
                    "accounting",
                    "action",
                    "child",
                    "session",
                    "delivery",
                ],
            }
            assert committed["backup_id"] == str(backup_id)
            with database.begin() as connection:
                capacity = connection.execute(
                    text(
                        "SELECT record FROM quarantine.control_records WHERE family='work_capacity'"
                    )
                ).scalar_one()
                actions = (
                    connection.execute(
                        text(
                            "SELECT record FROM quarantine.control_records "
                            "WHERE family='broker_actions'"
                        )
                    )
                    .scalars()
                    .all()
                )
            assert capacity == source_capacity
            preserved = next(row for row in actions if row["action_id"] == str(action))
            assert preserved["claim_id"] == str(claim) and preserved["state"] == "uncertain"
            # Status observes durable quarantine only; a lost reply grants no
            # execution authority and cannot release an unresolved reservation.
            administrator = create_pool(
                e.fixture.operator_settings().model_copy(update={"name": reader.name}),
                1,
                control=False,
            )
            try:
                with administrator.begin() as connection:
                    quoted = connection.dialect.identifier_preparer.quote(reader.role)
                    connection.exec_driver_sql(  # noqa: S608 -- quoted fixture role.
                        f"GRANT pg_write_all_data TO {quoted}"
                    )
                    connection.exec_driver_sql(
                        "GRANT USAGE ON SCHEMA quarantine TO pg_write_all_data"
                    )
                # NOINHERIT does not prevent an explicit SET ROLE. Prove the
                # actual inherited capability, rolling back the harmless write.
                with database.connect() as connection:
                    transaction = connection.begin()
                    try:
                        connection.exec_driver_sql("SET LOCAL ROLE pg_write_all_data")
                        assert (
                            connection.execute(
                                text("UPDATE quarantine.metadata SET imported_records=0")
                            ).rowcount
                            == 1
                        )
                    finally:
                        transaction.rollback()
                unsafe = subprocess.run(
                    [
                        sys.executable,
                        "-m",
                        "mycelial",
                        "backup",
                        "restore-status",
                        "--config",
                        str(config),
                    ],
                    text=True,
                    capture_output=True,
                    check=False,
                    timeout=30,
                )
                assert unsafe.returncode == 3, unsafe.stdout + unsafe.stderr
                assert unsafe.stdout == ""
                assert unsafe.stderr == "Backup operation failed: unsafe_restore_database_role.\n"
            finally:
                with administrator.begin() as connection:
                    quoted = connection.dialect.identifier_preparer.quote(reader.role)
                    connection.exec_driver_sql(  # noqa: S608 -- quoted fixture role.
                        f"REVOKE pg_write_all_data FROM {quoted}"
                    )
                administrator.dispose()
        finally:
            hidden_archive.rename(inputs["directory"])
            hidden_identity.rename(inputs["identity"])
            hidden_writer.rename(writer_password)
    finally:
        database.dispose()


def test_concurrent_restores_into_one_target_commit_exactly_once(
    creation_inputs: dict[str, Any],
    tmp_path: Path,
) -> None:
    """Two operators racing separate markers into one fresh target: one import commits.

    The loser is refused definitely, by catalogue uniqueness while the winner's
    transaction is open or by the fresh-target check after it commits. Its own
    marker never reports the winner's restore as its own.
    """
    inputs = creation_inputs
    e = inputs["environment"]
    backup = inputs["settings"].model_copy(
        update={
            "configuration_database": inputs["exporter"],
            "configuration_retention_seconds": e.settings.configuration_retention_seconds,
        }
    )
    with StreamingSnapshot(
        inputs["exporter"],
        configuration_seconds=e.settings.configuration_retention_seconds,
        lock_file=inputs["lock_file"],
    ) as snapshot:
        created = create_backup(
            snapshot,
            backup,
            age_binary=inputs["age"],
            recipients=(inputs["recipient"],),
            signing_key_file=inputs["signing_key"],
            signing_key_id="creation-owner-2026",
        )
    backup_id = UUID(created["backupId"])
    suffix = "restore_race_" + uuid4().hex[:10]
    reader_password = tmp_path / "race-reader.password"
    writer_password = tmp_path / "race-writer.password"
    write_private(reader_password, secrets.token_urlsafe(32))
    write_private(writer_password, secrets.token_urlsafe(32))
    reader = e.settings.database.model_copy(
        update={"name": suffix, "role": f"reader_{suffix}", "password_file": str(reader_password)}
    )
    writer = reader.model_copy(
        update={"role": f"writer_{suffix}", "password_file": str(writer_password)}
    )
    provision_database(e.fixture.operator_settings(), reader, writer)
    configs: list[Path] = []
    for name in ("first", "second"):
        directory = tmp_path / name
        directory.mkdir(mode=0o700)
        lines = [
            "version = 1",
            'mode = "quarantine"',
            f"age_binary = {json.dumps(str(inputs['age']))}",
            f"identity_file = {json.dumps(str(inputs['identity']))}",
            f"target_marker_file = {json.dumps(str(directory / 'target-marker.json'))}",
        ]
        backup_fields = backup.model_dump(exclude_none=True)
        source_database = backup_fields.pop("configuration_database")
        lines.extend(["", "[backup]"])
        lines.extend(f"{key} = {json.dumps(value)}" for key, value in backup_fields.items())
        for section, values in (
            ("backup.configuration_database", source_database),
            ("writer_database", writer.model_dump()),
            ("reader_database", reader.model_dump()),
        ):
            lines.extend(["", f"[{section}]"])
            lines.extend(f"{key} = {json.dumps(value)}" for key, value in values.items())
        config = directory / "restore.toml"
        write_private(config, "\n".join(lines) + "\n")
        configs.append(config)

    def cli(*arguments: str) -> list[str]:
        return [sys.executable, "-m", "mycelial", "backup", *arguments]

    processes = [
        subprocess.Popen(
            cli("restore", "--quarantine", "--config", str(config), "--backup-id", str(backup_id)),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        for config in configs
    ]
    outcomes = [process.communicate(timeout=120) for process in processes]
    codes = [process.returncode for process in processes]
    assert sorted(code == 0 for code in codes) == [False, True], outcomes
    winner = codes.index(0)
    loser_stdout, loser_stderr = outcomes[1 - winner]
    assert loser_stdout == ""
    assert loser_stderr in {
        "Backup operation failed: restore_quarantine_failed.\n",
        "Backup operation failed: restore_target_not_empty.\n",
    }
    report = json.loads(outcomes[winner][0])
    assert report["state"] == "quarantined"
    assert report["ready"] is report["dispatchAllowed"] is report["egressAllowed"] is False
    status = subprocess.run(
        cli("restore-status", "--config", str(configs[winner])),
        text=True,
        capture_output=True,
        check=False,
        timeout=60,
    )
    assert status.returncode == 0 and json.loads(status.stdout) == report
    loser_status = subprocess.run(
        cli("restore-status", "--config", str(configs[1 - winner])),
        text=True,
        capture_output=True,
        check=False,
        timeout=60,
    )
    assert loser_status.returncode != 0 and loser_status.stdout == ""
