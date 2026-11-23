"""Reference applications behave exactly as the Q7 contracts and fixtures specify."""

from __future__ import annotations

import ast
import hashlib
import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import jsonschema
import pytest

from examples.reference_apps.byte_checksum import ChecksumRejected, checksum_chunks, checksum_file
from examples.reference_apps.checksum_validator import validate_checksum
from examples.reference_apps.contracts import load_reference_contracts
from examples.reference_apps.csv_profile import ProfileRejected, profile_csv
from examples.reference_apps.profile_validator import validate_profile
from mycelial.decisions import DecisionRunner
from mycelial.policy import definition_reference
from mycelial.services.settings import ServiceFault
from mycelial.services.worker_catalog import WorkerCatalog, WorkerHandler
from mycelial.validation import assess_validation

pytestmark = [
    pytest.mark.acceptance("A14", "A16"),
    pytest.mark.usefixtures("generous_decision_budget"),
]

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "docs" / "contracts" / "v1"
FIXTURES = json.loads((CONTRACTS / "reference-applications.json").read_text())


def test_profiles_the_deterministic_fixture_exactly() -> None:
    data = (CONTRACTS / "reference-dataset.csv").read_bytes()
    assert profile_csv(data) == FIXTURES["csvFixture"]["expected"]


def test_fixture_bytes_match_the_spec_formula_and_pinned_identity() -> None:
    # Regenerate from the written rule (i = 0..999), independent of the profiler.
    lines = ["record_id,value,optional,group"]
    for i in range(1000):
        lines.append(f"r{i:04d},{10 * i},{'' if i % 10 == 0 else i},g{i % 4}")
    generated = ("\n".join(lines) + "\n").encode()
    on_disk = (CONTRACTS / "reference-dataset.csv").read_bytes()
    pinned = FIXTURES["csvFixture"]
    assert generated == on_disk
    assert len(on_disk) == pinned["sizeBytes"]
    assert hashlib.sha256(on_disk).hexdigest() == pinned["sha256"]


def test_numeric_text_and_empty_columns_with_exact_rounding() -> None:
    data = (
        b"\xef\xbb\xbf a ,b,c,d\r\n"
        b"0.0000005,=SUM(A1),,-0.0000004\r\n"
        b"0.0000015,1,\t ,-0\r\n"
        b"2,1e3,,0.000000\r\n"
    )
    assert profile_csv(data) == {
        "rowCount": 3,
        "columnCount": 4,
        "columns": [
            {
                "name": "a",
                "missingCount": 0,
                "kind": "text",  # 7 fraction digits is not the bounded syntax
            },
            {"name": "b", "missingCount": 0, "kind": "text"},
            {"name": "c", "missingCount": 3, "kind": "empty"},
            {"name": "d", "missingCount": 0, "kind": "text"},
        ],
    }


def test_half_even_mean_and_negative_zero_normalisation() -> None:
    data = b"x,y\n0.000001,-0.000001\n0.000002,0\n0,-0.000000\n0.000002,0\n"
    # x: sum 0.000005 / 4 = 0.00000125 -> 0.000001; y: mean -0.00000025 -> -0.000000 -> 0.
    assert profile_csv(data)["columns"] == [
        {
            "name": "x",
            "missingCount": 0,
            "kind": "numeric",
            "numeric": {"count": 4, "min": "0.000000", "max": "0.000002", "mean": "0.000001"},
        },
        {
            "name": "y",
            "missingCount": 0,
            "kind": "numeric",
            "numeric": {"count": 4, "min": "-0.000001", "max": "0.000000", "mean": "0.000000"},
        },
    ]


def test_mean_ties_round_to_even_not_up() -> None:
    # 0.0000025 -> 0.000002 (half-up would give 0.000003); 0.0000035 -> 0.000004.
    data = b"t,u\n0.000005,0.000007\n0,0\n"
    means = [column["numeric"]["mean"] for column in profile_csv(data)["columns"]]
    assert means == ["0.000002", "0.000004"]


def test_non_tie_means_round_to_nearest_and_large_values_stay_exact() -> None:
    data = b"m,big\n0.000003,999999999999.999999\n0,999999999999.999999\n0,0\n0,1\n"
    # m: 0.000003 / 4 = 0.00000075 -> 0.000001 (not a tie). big: exact 18-digit sum.
    columns = profile_csv(data)["columns"]
    assert columns[0]["numeric"]["mean"] == "0.000001"
    assert columns[1]["numeric"] == {
        "count": 4,
        "min": "0.000000",
        "max": "999999999999.999999",
        "mean": "500000000000.250000",
    }


@pytest.mark.parametrize(
    ("cell", "kind"),
    [
        ("007", "text"),
        ("1.", "text"),
        (".5", "text"),
        ("+1", "text"),
        ("NaN", "text"),
        ("Infinity", "text"),
        ("1E2", "text"),
        ("1234567890123456789", "text"),  # 19 digits
        ("123456789012.345678", "numeric"),  # exactly 18 digits
        ("-0", "numeric"),
        ('"  42 "', "numeric"),  # quoted cells are trimmed for interpretation
    ],
)
def test_numeric_syntax_boundaries(cell: str, kind: str) -> None:
    column = profile_csv(f"v\n{cell}\n".encode())["columns"][0]
    assert column["kind"] == kind


def test_quoted_fields_may_hold_commas_quotes_and_newlines() -> None:
    data = b'id,note\n1,"a, ""b""\r\nc"\n2,plain\n'
    assert profile_csv(data)["rowCount"] == 2


def test_header_only_input_has_zero_rows_and_empty_columns() -> None:
    assert profile_csv(b"a,b") == {
        "rowCount": 0,
        "columnCount": 2,
        "columns": [
            {"name": "a", "missingCount": 0, "kind": "empty"},
            {"name": "b", "missingCount": 0, "kind": "empty"},
        ],
    }


@pytest.mark.parametrize(
    ("data", "code"),
    [
        (b"", "missing_header"),
        (b"a,b\n\n1,2\n", "empty_record"),
        (b"a,b\n1,2\n\n", "empty_record"),
        (b"\n", "empty_record"),
        (b"a,,c\n", "empty_header"),
        (b"a, \t\n", "empty_header"),
        (b"a, a\n", "duplicate_header"),
        (b"a,b\n1\n", "row_width_mismatch"),
        (b"a,b\n1,2,3\n", "row_width_mismatch"),
        (b'a\n"open\n', "malformed_quoting"),
        (b'a\nx"y\n', "malformed_quoting"),
        (b'a\n"x"y\n', "malformed_quoting"),
        (b'a\n "x"\n', "malformed_quoting"),
        (b"a\r1\r", "malformed_line_ending"),
        (b"a\n\xff\n", "invalid_utf8"),
        (b"a\n\xed\xa0\x80\n", "invalid_utf8"),  # encoded surrogate
        (b"\xfe\xffa\n", "invalid_utf8"),  # UTF-16 BOM is not accepted
        (("h" * 129 + "\n").encode(), "header_too_long"),
        ((",".join(f"c{i}" for i in range(33)) + "\n").encode(), "too_many_columns"),
    ],
)
def test_rejects_inputs_outside_the_contract(data: bytes, code: str) -> None:
    with pytest.raises(ProfileRejected) as rejected:
        profile_csv(data)
    assert rejected.value.code == code


def test_rejection_reasons_never_echo_input_values() -> None:
    with pytest.raises(ProfileRejected) as rejected:
        profile_csv(b'secret-header\n"secret-value\n')
    assert "secret" not in str(rejected.value)


def test_row_column_and_byte_bounds_hold_at_the_limit() -> None:
    rows = b"v\n" + b"1\n" * 10000
    assert profile_csv(rows)["rowCount"] == 10000
    with pytest.raises(ProfileRejected, match="too_many_rows"):
        profile_csv(rows + b"1\n")
    with pytest.raises(ProfileRejected, match="input_too_large"):
        profile_csv(b"v\n" + b" " * 1048575)
    header = ",".join(f"c{i}" for i in range(32)).encode()
    assert profile_csv(header)["columnCount"] == 32


def test_requester_constraints_only_tighten_bounds() -> None:
    with pytest.raises(ProfileRejected, match="too_many_rows"):
        profile_csv(b"v\n1\n2\n", max_rows=1)
    with pytest.raises(ProfileRejected, match="too_many_columns"):
        profile_csv(b"a,b\n", max_columns=1)
    with pytest.raises(ProfileRejected, match="input_too_large"):
        profile_csv(b"a\n", max_input_bytes=1)
    with pytest.raises(ProfileRejected, match="invalid_constraints"):
        profile_csv(b"a\n", max_rows=10001)


def test_output_conforms_to_the_pinned_output_schema() -> None:
    schema = FIXTURES["capabilities"][0]["body"]["outputSchema"]
    for data in (b"a,b,c\n1,x,\n-2.5,y,\n", (CONTRACTS / "reference-dataset.csv").read_bytes()):
        jsonschema.Draft202012Validator(schema).validate(profile_csv(data))


@pytest.mark.parametrize("fixture", FIXTURES["checksumFixtures"])
def test_checksum_fixtures_including_empty_content(fixture: dict[str, Any]) -> None:
    content = fixture["utf8"].encode()
    chunks = [content[i : i + 1] for i in range(len(content))]
    assert checksum_chunks(iter(chunks)) == fixture["expected"]


def test_checksum_pinned_constants_match_published_sha256_test_vectors() -> None:
    # FIPS 180-2 / NIST examples, independent of the fixture file and implementation.
    vectors = {
        "": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        "abc": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
    }
    assert {f["utf8"]: f["expected"]["sha256"] for f in FIXTURES["checksumFixtures"]} == vectors


def test_checksum_stops_reading_once_the_bound_is_exceeded() -> None:
    consumed: list[int] = []

    def source() -> Iterator[bytes]:
        for index in range(10):
            consumed.append(index)
            yield b"x" * 4

    assert checksum_chunks(iter([b"x" * 8]), max_bytes=8)["sizeBytes"] == 8
    with pytest.raises(ChecksumRejected, match="input_too_large"):
        checksum_chunks(source(), max_bytes=8)
    assert consumed == [0, 1, 2]
    with pytest.raises(ChecksumRejected, match="invalid_constraints"):
        checksum_chunks(iter([]), max_bytes=67108865)


def test_checksum_rejects_non_bytes_chunks() -> None:
    with pytest.raises(ChecksumRejected, match="invalid_chunk"):
        checksum_chunks(iter(["text"]))  # type: ignore[arg-type]


def test_checksum_file_streams_regular_files_and_refuses_symlinks(tmp_path: Path) -> None:
    target = tmp_path / "data.bin"
    target.write_bytes(b"abc")
    assert checksum_file(target) == FIXTURES["checksumFixtures"][1]["expected"]
    link = tmp_path / "link"
    link.symlink_to(target)
    with pytest.raises(ChecksumRejected, match="unsafe_input"):
        checksum_file(link)
    with pytest.raises(ChecksumRejected, match="unsafe_input"):
        checksum_file(tmp_path)


def test_checksum_file_refuses_fifos_without_blocking(tmp_path: Path) -> None:
    fifo = tmp_path / "pipe"
    os.mkfifo(fifo)
    with pytest.raises(ChecksumRejected, match="unsafe_input"):
        checksum_file(fifo)


def test_reference_contracts_verify_against_their_pinned_digests() -> None:
    contracts = load_reference_contracts()
    assert set(contracts) == {"profile.csv", "checksum.bytes"}
    for publication in FIXTURES["capabilities"]:
        assert contracts[publication["contractRef"]["name"]] == publication


def test_tampered_reference_contract_is_refused(tmp_path: Path) -> None:
    tampered = json.loads(json.dumps(FIXTURES))
    tampered["capabilities"][1]["body"]["supportedConstraints"]["properties"]["maxInputBytes"][
        "maximum"
    ] = 2**40
    path = tmp_path / "reference-applications.json"
    path.write_text(json.dumps(tampered))
    with pytest.raises(ServiceFault):
        load_reference_contracts(path)


PROFILE_EXPECTED = FIXTURES["csvFixture"]["expected"]
CHECKSUM_EXPECTED = FIXTURES["checksumFixtures"][1]["expected"]


def check(validator: Any, result: Any, expected: Any = None) -> dict[str, str]:
    criteria = {} if expected is None else {"expected": expected}
    output: dict[str, str] = validator({"result": result, "criteria": criteria, "evidence": []})
    return output


def test_profile_validator_passes_only_the_pinned_expected_profile() -> None:
    assert check(validate_profile, PROFILE_EXPECTED, PROFILE_EXPECTED) == {
        "state": "passed",
        "reasonCode": "matches_expected",
    }
    altered = json.loads(json.dumps(PROFILE_EXPECTED))
    altered["columns"][1]["numeric"]["mean"] = "4995.000001"
    assert check(validate_profile, altered, PROFILE_EXPECTED) == {
        "state": "failed",
        "reasonCode": "mismatch",
    }


def test_profile_validator_rejects_internally_inconsistent_results() -> None:
    inconsistent = json.loads(json.dumps(PROFILE_EXPECTED))
    inconsistent["columns"][2]["missingCount"] = 99
    assert check(validate_profile, inconsistent, inconsistent)["reasonCode"] == "inconsistent"
    inconsistent = json.loads(json.dumps(PROFILE_EXPECTED))
    inconsistent["columnCount"] = 5
    assert check(validate_profile, inconsistent, inconsistent)["state"] == "failed"


def test_checksum_validator_compares_digest_and_length() -> None:
    assert check(validate_checksum, CHECKSUM_EXPECTED, CHECKSUM_EXPECTED)["state"] == "passed"
    shorter = {**CHECKSUM_EXPECTED, "sizeBytes": 2}
    assert check(validate_checksum, shorter, CHECKSUM_EXPECTED) == {
        "state": "failed",
        "reasonCode": "mismatch",
    }


@pytest.mark.parametrize(
    "validator", [lambda p: validate_profile(p), lambda p: validate_checksum(p)]
)
def test_validators_without_pinned_criteria_are_unverified(validator: Any) -> None:
    assert check(validator, {"anything": 1}) == {
        "state": "unverified",
        "reasonCode": "no_expected_output",
    }
    malformed = validator({"result": {}, "criteria": "nope", "evidence": []})
    assert malformed["state"] == "unverified"


@pytest.mark.parametrize("module", ["profile_validator.py", "checksum_validator.py"])
def test_validators_are_independent_of_provider_implementations(module: str) -> None:
    source = (ROOT / "examples" / "reference_apps" / module).read_text()
    imported = {
        alias.name.split(".")[0] if isinstance(node, ast.Import) else (node.module or "")
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Import | ast.ImportFrom)
        for alias in node.names
    }
    assert not any("csv" in name or "checksum" in name or "examples" in name for name in imported)
    assert "hashlib" not in imported  # requester checks use pinned constants


def installed_validator(tmp_path: Path, module: str) -> WorkerHandler:
    """Install an unchanged reference validator file as an operator-pinned decision script."""
    script = tmp_path / module
    script.write_bytes((ROOT / "examples" / "reference_apps" / module).read_bytes())
    script.chmod(0o600)
    registration: dict[str, Any] = {
        "handlerRef": {"name": "reference-" + module[:-3], "version": "1", "sha256": "0" * 64},
        "role": "result_validator",
        "imageDigest": "sha256:" + hashlib.sha256(script.read_bytes()).hexdigest(),
        "launchProfileRef": {"name": "trusted-python", "version": "1", "sha256": "a" * 64},
        "entrypointAlias": "check",
        "inputSchema": {"type": "object", "required": ["result", "criteria", "evidence"]},
        "outputSchema": {},
    }
    registration["handlerRef"] = definition_reference(registration)
    catalog = tmp_path / "catalog.json"
    catalog.write_text(
        json.dumps(
            {
                "version": 1,
                "handlers": [{"registration": registration, "script": str(script), "adapters": []}],
            }
        )
    )
    catalog.chmod(0o600)
    return WorkerCatalog(str(catalog)).decision(registration["handlerRef"])


def decision_job(handler: WorkerHandler) -> dict[str, Any]:
    now = datetime.now(UTC)

    def stamp(moment: datetime) -> str:
        return moment.isoformat().replace("+00:00", "Z")

    return dict(
        jobId=str(uuid4()),
        agentId=str(uuid4()),
        attemptId=str(uuid4()),
        generation=1,
        context={"kind": "goal", "goalRef": {"agentId": str(uuid4()), "goalId": str(uuid4())}},
        role="result_validator",
        handlerRef=handler.registration["handlerRef"],
        launchProfileRef=handler.registration["launchProfileRef"],
        inputRefs=[],
        state="running",
        createdAt=stamp(now),
        updatedAt=stamp(now),
        # The original task deadline; the runtime still applies its own 2 s validator
        # budget and 5 s startup cap independently of this window.
        completeBy=stamp(now + timedelta(seconds=60)),
    )


@pytest.mark.parametrize(
    ("module", "expected", "result", "state"),
    [
        ("profile_validator.py", PROFILE_EXPECTED, PROFILE_EXPECTED, "passed"),
        ("profile_validator.py", PROFILE_EXPECTED, {**PROFILE_EXPECTED, "rowCount": 999}, "failed"),
        ("checksum_validator.py", CHECKSUM_EXPECTED, CHECKSUM_EXPECTED, "passed"),
        ("checksum_validator.py", None, CHECKSUM_EXPECTED, "unverified"),
    ],
)
def test_installed_validator_scripts_run_through_the_decision_runtime(
    tmp_path: Path, module: str, expected: Any, result: Any, state: str
) -> None:
    handler = installed_validator(tmp_path, module)
    criteria = {} if expected is None else {"expected": expected}
    outcome = DecisionRunner().run(
        handler,
        decision_job(handler),
        {"result": result, "criteria": criteria, "evidence": []},
        guard=lambda: None,
    )
    assert outcome.state == "valid"
    assert outcome.output is not None and outcome.output["state"] == state
    assert assess_validation(True, True, outcome)[0] == state


def test_installed_validator_stops_when_live_authority_is_withdrawn(tmp_path: Path) -> None:
    handler = installed_validator(tmp_path, "checksum_validator.py")

    def withdrawn() -> None:
        raise ServiceFault("authority_revoked", 403)

    outcome = DecisionRunner().run(
        handler,
        decision_job(handler),
        {"result": CHECKSUM_EXPECTED, "criteria": {"expected": CHECKSUM_EXPECTED}, "evidence": []},
        guard=withdrawn,
    )
    assert outcome.state == "unverified" and outcome.output is None
    assert outcome.process is not None and outcome.process.execution == "not_started"


def test_framework_core_carries_no_reference_application_behaviour() -> None:
    core = ROOT / "src" / "mycelial"
    for path in core.rglob("*.py"):
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                modules = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom):
                modules = [node.module or ""]
            else:
                continue
            for module in modules:
                assert module.split(".")[0] not in {"csv", "examples"}, path
        text = path.read_text()
        assert "profile.csv" not in text and "checksum.bytes" not in text, path


def test_single_column_missing_cell_is_quoted_not_an_empty_record() -> None:
    assert profile_csv(b'v\n1\n""\n3\n')["columns"][0] == {
        "name": "v",
        "missingCount": 1,
        "kind": "numeric",
        "numeric": {"count": 2, "min": "1.000000", "max": "3.000000", "mean": "2.000000"},
    }


def test_validators_distinguish_json_types() -> None:
    expected = {"sha256": CHECKSUM_EXPECTED["sha256"], "sizeBytes": 1}
    for wrong in (True, 1.0):
        result = {**expected, "sizeBytes": wrong}
        assert check(validate_checksum, result, expected)["state"] == "failed"
    boolean_rows = {**PROFILE_EXPECTED, "rowCount": True}
    assert check(validate_profile, boolean_rows, boolean_rows)["reasonCode"] == "inconsistent"
    unknown_kind = json.loads(json.dumps(PROFILE_EXPECTED))
    unknown_kind["columns"][0]["kind"] = "other"
    assert check(validate_profile, unknown_kind, unknown_kind)["reasonCode"] == "inconsistent"


def test_oversized_or_malformed_contract_documents_are_refused(tmp_path: Path) -> None:
    path = tmp_path / "reference-applications.json"
    path.write_bytes(b" " * 1048577)
    with pytest.raises(ValueError, match="too_large"):
        load_reference_contracts(path)
    path.write_text('{"capabilities": {}}')
    with pytest.raises(ValueError, match="unexpected_reference_capabilities"):
        load_reference_contracts(path)
