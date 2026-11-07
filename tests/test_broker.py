"""Exercise installed broker manifests and the explicit bounded HTTPS seam."""

from __future__ import annotations

from pathlib import Path

import pytest

pytestmark = pytest.mark.acceptance("A06", "A53", "A66", "A67")


def test_manifest_pins_destination_and_rejects_path_escape_and_unapproved_addresses() -> None:
    from mycelial.broker import OperationManifest
    from mycelial.services.settings import ServiceFault

    manifest = OperationManifest(
        name="ledger",
        version="1",
        origin="https://ledger.example/",
        method="POST",
        path_families=("/effects/",),
        input_schema={"type": "object"},
        output_schema={"type": "object"},
        retry_safety="no_automatic_repeat",
    )
    assert manifest.destination("/effects/add") == "https://ledger.example/effects/add"
    for path in (
        "https://other.example/effects/",
        "/effects/../admin",
        "/effects/%2fadmin",
        "/admin",
        "/effects/x?next=y",
    ):
        with pytest.raises(ServiceFault):
            manifest.destination(path)
    assert manifest.address("8.8.8.8") == "8.8.8.8"
    for address in (
        "127.0.0.1",
        "10.0.0.1",
        "169.254.169.254",
        "::1",
        "fe80::1",
        "::ffff:127.0.0.1",
        "224.0.0.1",
        "fe80::1%eth0",
    ):
        with pytest.raises(ServiceFault):
            manifest.address(address)
    private = manifest.model_copy(update={"private_addresses": ("127.0.0.1",)})
    assert private.address("127.0.0.1") == "127.0.0.1"
    with pytest.raises(ServiceFault):
        private.address("127.0.0.2")


def test_https_transport_checks_authority_before_sending_and_never_follows_redirects(
    tmp_path: Path,
) -> None:
    from datetime import UTC, datetime, timedelta

    from mycelial.broker import OperationManifest
    from mycelial.broker_http import BrokerHttp, DispatchDenied, SendAuthority
    from mycelial.services.settings import ServiceFault
    from tools.broker_fixture import EffectLedger

    with EffectLedger(tmp_path) as ledger:
        manifest = OperationManifest(
            name="ledger",
            version="1",
            origin=ledger.origin,
            method="POST",
            path_families=("/effects/",),
            input_schema=True,
            output_schema=True,
            secret_handle="ledger",  # noqa: S106 - a public handle, never a credential value.
            retry_safety="no_automatic_repeat",
            private_addresses=("127.0.0.1", "::1"),
        )
        transport = BrokerHttp(tls=ledger.tls)
        until = datetime.now(UTC) + timedelta(seconds=20)

        def deny() -> SendAuthority:
            raise ServiceFault("policy_changed", 403)

        try:
            with pytest.raises(DispatchDenied):
                transport.send(manifest, "/effects/add", b"{}", until, deny)
            assert ledger.effects == []
            response = transport.send(
                manifest,
                "/effects/redirect",
                b"{}",
                until,
                lambda: SendAuthority("synthetic-secret", until),
            )
            assert response.status == 307
            assert ledger.effects == []
            response = transport.send(
                manifest,
                "/effects/add",
                b"{}",
                until,
                lambda: SendAuthority("synthetic-secret", until),
            )
            assert response.status == 200
            assert ledger.effects == [{}]
        finally:
            transport.close()


def test_registry_snapshots_schemas_and_requires_exact_manifest_identity() -> None:
    from mycelial.broker import OperationManifest, OperationRegistry
    from mycelial.policy import definition_reference
    from mycelial.services.settings import ServiceFault

    schema = {"type": "object", "additionalProperties": False}
    manifest = OperationManifest(
        name="ledger",
        version="1",
        origin="https://ledger.example/",
        method="POST",
        path_families=("/effects/",),
        input_schema=schema,
        output_schema=True,
        retry_safety="no_automatic_repeat",
    )
    reference = definition_reference(manifest.model_dump(mode="json"))
    registry = OperationRegistry((manifest,))
    manifest.input_schema["additionalProperties"] = True  # type: ignore[index]
    selected = registry.resolve(reference)
    assert selected.input_schema == {"type": "object", "additionalProperties": False}
    with pytest.raises(ServiceFault, match="operation_unavailable"):
        registry.resolve({**reference, "sha256": "a" * 64})


def test_transport_clamps_trickling_response_to_fresh_authority_deadline(tmp_path: Path) -> None:
    import time
    from datetime import UTC, datetime, timedelta

    from mycelial.broker import OperationManifest
    from mycelial.broker_http import BrokerHttp, SendAuthority
    from mycelial.services.settings import ServiceFault
    from tools.broker_fixture import EffectLedger

    with EffectLedger(tmp_path) as ledger:
        manifest = OperationManifest(
            name="ledger",
            version="1",
            origin=ledger.origin,
            method="POST",
            path_families=("/effects/",),
            input_schema=True,
            output_schema=True,
            retry_safety="no_automatic_repeat",
            secret_handle="ledger",  # noqa: S106 - public credential handle.
            private_addresses=("127.0.0.1", "::1"),
        )
        transport = BrokerHttp(tls=ledger.tls)
        started = time.monotonic()
        try:
            with pytest.raises(ServiceFault, match="external_effect_unknown"):
                transport.send(
                    manifest,
                    "/effects/trickle",
                    b"{}",
                    datetime.now(UTC) + timedelta(seconds=20),
                    lambda: SendAuthority(
                        "synthetic-secret", datetime.now(UTC) + timedelta(seconds=0.25)
                    ),
                )
            assert time.monotonic() - started < 1.5
            assert ledger.effects == [{}]
        finally:
            transport.close()


def test_timed_out_guards_keep_bounded_capacity_and_can_never_send_late(tmp_path: Path) -> None:
    import threading
    import time
    from datetime import UTC, datetime, timedelta

    from mycelial.broker import OperationManifest
    from mycelial.broker_http import BrokerHttp, DispatchDenied, SendAuthority
    from tools.broker_fixture import EffectLedger

    with EffectLedger(tmp_path) as ledger:
        manifest = OperationManifest(
            name="ledger",
            version="1",
            origin=ledger.origin,
            method="POST",
            path_families=("/effects/",),
            input_schema=True,
            output_schema=True,
            secret_handle="ledger",  # noqa: S106 - public handle.
            retry_safety="no_automatic_repeat",
            private_addresses=("127.0.0.1", "::1"),
        )
        transport = BrokerHttp(tls=ledger.tls)
        released = threading.Event()
        entered: list[int] = []

        def blocked() -> SendAuthority:
            entered.append(1)
            released.wait(10)
            return SendAuthority("synthetic-secret", datetime.now(UTC) + timedelta(seconds=20))

        try:
            for count in range(4):
                started = time.monotonic()
                with pytest.raises(DispatchDenied, match="authority_expired"):
                    transport.send(
                        manifest,
                        "/effects/add",
                        b"{}",
                        datetime.now(UTC) + timedelta(seconds=1),
                        blocked,
                    )
                assert time.monotonic() - started < 1.6
                assert len(entered) == count + 1
            with pytest.raises(DispatchDenied, match="rate_limited"):
                transport.send(
                    manifest,
                    "/effects/add",
                    b"{}",
                    datetime.now(UTC) + timedelta(seconds=3),
                    blocked,
                )
            assert len(entered) == 4 and ledger.effects == []
        finally:
            released.set()
            transport.close()
        assert ledger.effects == []
