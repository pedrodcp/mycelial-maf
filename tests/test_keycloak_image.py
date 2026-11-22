"""Check the optimized issuer image cache key and reuse decision without Docker or Java."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from tools import keycloak_provider as kp

BASE = "quay.io/keycloak/keycloak:26.8.1@sha256:" + "a" * 64
MANIFEST = {"providerSha256": "b" * 64, "classpath": []}


class FakeDocker:
    """Answer image inspection from a fixed label set and record every command."""

    def __init__(self, labels: dict[str, str] | None) -> None:
        self.labels = labels
        self.calls: list[tuple[str, ...]] = []

    def __call__(self, *arguments: str, timeout: int = 120) -> str:
        self.calls.append(arguments)
        if arguments[:2] == ("image", "inspect"):
            if self.labels is None:
                raise RuntimeError("fixture_container_command_failed")
            return json.dumps(self.labels)
        raise AssertionError(f"unexpected container command: {arguments}")


@pytest.fixture
def isolated(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Use a qualified fake compiler, an empty memo and a temporary evidence file."""
    monkeypatch.setattr(kp, "qualified_java_tools", lambda: ("javac", "jar", "javac 21.0.13"))
    monkeypatch.setattr(kp, "_optimized", {})
    evidence = tmp_path / "identity-provider-manifest.json"
    monkeypatch.setattr(kp, "_EVIDENCE", evidence)
    return evidence


def test_input_digest_is_stable_and_covers_base_compiler_and_options(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    digest = kp.optimized_input_digest(BASE, "javac 21.0.13")
    assert digest == kp.optimized_input_digest(BASE, "javac 21.0.13")
    assert digest != kp.optimized_input_digest(BASE.replace("a", "c"), "javac 21.0.13")
    assert digest != kp.optimized_input_digest(BASE, "javac 21.0.14")
    monkeypatch.setattr(kp, "BUILD_OPTIONS", ("--db=postgres", "--features=preview"))
    assert digest != kp.optimized_input_digest(BASE, "javac 21.0.13")


def test_matching_label_reuses_image_and_restores_evidence(isolated: Path) -> None:
    key = kp.optimized_input_digest(BASE, "javac 21.0.13")
    docker = FakeDocker({kp.INPUT_LABEL: key, kp.MANIFEST_LABEL: json.dumps(MANIFEST)})
    tag = kp.optimized_issuer_image(BASE, docker, [])
    assert tag == f"{kp.OPTIMIZED_REPOSITORY}:{key[:32]}"
    assert json.loads(isolated.read_text()) == MANIFEST
    # The per-process memo answers repeat calls without touching the engine.
    assert kp.optimized_issuer_image(BASE, docker, []) == tag
    assert len(docker.calls) == 1


@pytest.mark.parametrize("labels", [None, {kp.INPUT_LABEL: "stale"}, {}])
def test_missing_or_stale_image_is_rebuilt(
    monkeypatch: pytest.MonkeyPatch, isolated: Path, labels: dict[str, str] | None
) -> None:
    built: list[str] = []
    key = kp.optimized_input_digest(BASE, "javac 21.0.13")

    def build(base: str, docker: Any, containers: list[str], tag: str, digest: str) -> Any:
        built.append(tag)
        assert digest == key
        return {kp.INPUT_LABEL: key, kp.MANIFEST_LABEL: json.dumps(MANIFEST)}

    monkeypatch.setattr(kp, "_build_optimized", build)
    tag = kp.optimized_issuer_image(BASE, FakeDocker(labels), [])
    assert built == [tag]
    assert json.loads(isolated.read_text()) == MANIFEST
