# Reference applications

Ticket [33](../../.scratch/framework-implementation/issues/33-reference-application-examples.md),
reference-application slice (criteria 1, in part, and 2). This slice ships the two
Q7 synthetic capabilities, `profile.csv` and `checksum.bytes`, as application code
in [`examples/reference_apps/`](../../examples/reference_apps/), outside the
`mycelial` package. The framework core gains no CSV, checksum or dataset
behaviour, and a test enforces that. The wheel still packages only `src/mycelial`.

The multi-agent demonstrations (criteria 3–5) are **not** in this slice. Their
blocking gap is described under [Remaining work](#remaining-work).

## Modules

| Module | Role | Imports |
| --- | --- | --- |
| `contracts.py` | Loads [reference-applications.json](../contracts/v1/reference-applications.json) and re-identifies each publication with `CapabilityDefinition.from_publication`. A changed schema or bound is refused instead of being published under the old digest. | public SDK |
| `csv_profile.py` | Provider logic for `profile.csv` v1: `profile_csv(data, max_rows=, max_columns=, max_input_bytes=)` | stdlib only |
| `byte_checksum.py` | Provider logic for `checksum.bytes` v1: `checksum_chunks(chunks, max_bytes=)` and `checksum_file(path)` | stdlib only |
| `profile_validator.py` | Requester `result_validator` for profile results | stdlib; `mycelial.worker_channel` in `main` |
| `checksum_validator.py` | Requester `result_validator` for checksum results | stdlib; `mycelial.worker_channel` in `main` |

The provider modules are self-contained, so they can be vendored unchanged into
an installed handler image.

## `profile.csv` rules

These are the [Q7 rules](../../.scratch/framework/workload-and-release.md#reference-fixtures-and-developer-experience),
as implemented:

- At most 1 MiB of input. Strict UTF-8, with one optional leading UTF-8 BOM
  stripped. Other BOMs, invalid sequences and encoded surrogates are rejected.
- Records end with LF or CRLF; a final terminator is optional. A bare CR
  outside quotes is `malformed_line_ending`.
- Quoting follows RFC 4180 strictly. A quote may only open a field; `""` escapes a
  quote inside a quoted field. Quoted fields may contain commas, CR and LF. Any
  other quote placement, including a space before an opening quote, is
  `malformed_quoting`.
- The header has 1–32 columns. Names are trimmed of ASCII spaces/tabs and must be
  nonempty, unique and at most 128 characters (the output schema bound).
- There are at most 10,000 data rows. An empty physical record anywhere is
  rejected (`empty_record`). Every row must have the header's width. A header
  with no data rows is valid: `rowCount` is 0 and every column is `empty`.
- Cells are trimmed of ASCII spaces/tabs before interpretation; an empty result
  is missing. A numeric cell matches `-?(0|[1-9][0-9]*)(\.[0-9]{1,6})?` with at
  most 18 digits. Leading `+`, redundant leading zeros, exponents, `NaN` and
  `Infinity` are not numeric.
- A column with any nonempty non-numeric cell is `text`. A column with no
  nonempty cell is `empty`. Otherwise it is `numeric`, with `count` covering
  nonmissing cells only.
- Values are built as `Decimal` from the exact source text, never through a
  binary float. Sums use a 40-digit context. min/max/mean are quantised to six
  places with round-half-even, and negative zero becomes `0.000000`.
- Nothing is evaluated: `=SUM(A1)` is text. The output contains no cell values.

Two rules above are interpretations, not literal Q7 text, and are stated here so
they can be revisited:

- `header_too_long`: the Q7 rules set no name length, but the pinned output
  schema limits `name` to 128 characters, so longer names are rejected rather
  than producing schema-invalid output.
- A quote after leading spaces (` "1"`) is `malformed_quoting`, following strict
  RFC 4180 instead of guessing whether the spaces belong to the field.

A record holding only `""` is not an empty physical record: it is one missing
cell. This is how a single-column file expresses a missing value.

Rejections raise `ProfileRejected` with a fixed reason code that never echoes
input. Requester `supportedConstraints` map to the keyword limits. A value above
a contract maximum is `invalid_constraints`, so a constraint can only tighten a
bound.

## `checksum.bytes` rules

`checksum_chunks` treats content as opaque and returns `{"sha256", "sizeBytes"}`.
It stops reading at the first chunk that would exceed `max_bytes` (default and
maximum 64 MiB), so oversized input is never fully consumed. `checksum_file` is
a local developer helper. It opens with `O_NOFOLLOW | O_NONBLOCK` and accepts
regular files only, refusing symlinks, directories and FIFOs.

## Independent requester validators

Each validator receives the decision-runtime validation payload
`{"result", "criteria", "evidence"}` and returns a `ValidatorOutput`:

| Situation | `state` / `reasonCode` |
| --- | --- |
| criteria lack a pinned `expected` output | `unverified` / `no_expected_output` |
| result is internally inconsistent (profile counts, checksum fields) | `failed` / `inconsistent` |
| result differs from the pinned expectation | `failed` / `mismatch` |
| exact match | `passed` / `matches_expected` |

As the Q7 rules require, validators use pinned constants that the requester
derives independently. They never import or re-run provider code, and the
checksum validator never hashes content. A test enforces this by inspecting each
validator's imports. Install a validator as an operator-pinned decision script
(trusted-process for development, restricted container for supported
execution), register it as a `result_validator` definition, and pin it through
`ValidationStore.pin` ([validation guide](validation.md)). Its two-second
budget and five-second startup cap are enforced by the runtime.

## Installing the provider handlers

Each capability module runs unchanged as a trusted-process handler. Install both
and write their worker catalog with:

```sh
python -m examples.reference_apps.catalog /protected/reference-handlers
```

This copies `csv_profile.py` and `byte_checksum.py` into the private directory
(mode 0600) and writes `workers.json`. Each entry binds the exact pinned
`contractRef`, the contract's own input and output schemas and the installed
script's SHA-256. Point the service's `worker_catalog` at that file, install
`WorkerStore(received=..., staging_root=...)` for staged input
([workers guide](workers.md#staged-artifact-input)), then register and activate
each printed `handlerRef` with `mycelial definition register --kind custom_handler`
and `mycelial definition activate`.

At run time the handler reads the received artifact through
`JobChannel.artifact` and applies the requester's constraints from
`JobChannel.constraints` (`maxRows`, `maxColumns`, `maxInputBytes`), which may
only tighten the contract maxima. A rejection exits without echoing input, so the
requester sees the fixed `worker_failed` outcome. Restricted-container
execution is not available yet ([ticket 56](../../.scratch/framework-implementation/issues/56-restricted-artifact-input.md)).

## Fixtures

- `reference-dataset.csv` is regenerated in the test from the written rule
  (`i = 0..999`). Its bytes, length and SHA-256 must match the pinned identity.
  The profiler must then reproduce the pinned expected profile exactly.
- The checksum fixtures (empty content and `abc`) are checked against the
  published FIPS 180-2 SHA-256 test vectors, independently of the fixture file.

## Verification

```sh
.venv/bin/python -m pytest tests/test_reference_apps.py
```

The tests cover contract-digest verification and tamper refusal, every CSV rule
and boundary, checksum fixtures and stream bounds, file-type refusal, both
validators, and the framework-core boundary. They also run both validator files,
unchanged, through `WorkerCatalog` → `DecisionRunner`, including a run where live
authority is withdrawn before dispatch.

Performance note: in the WSL2 development environment, a cold worker import of
`mycelial.worker_channel` takes about 4 s under the worker's
`PYTHONMALLOC=malloc` and 256 MiB address-space limit. That is close to the 5 s
decision startup cap. About 1.7 s of it is `rfc3987_syntax` building its grammar
at import. Install with compiled bytecode (`python -m compileall .venv/lib`),
because workers run with `-B` and otherwise recompile everything on every job.

## Remaining work

- **Provider handlers need a worker artifact-input seam.** Both contracts take an
  `artifactRef` input. A trusted-process or restricted worker currently receives
  only the bounded JSON task input, and the job channel has no way to read the
  referenced artifact bytes. `OriginStore.load` refuses file-backed objects, and
  `ArtifactStore` reads are owner/disclosure operations, not worker input. This
  slice therefore ships tested provider logic but no installed provider handler
  scripts or catalog entries. The user chose staged read-only worker
  input ([proposal](../../.scratch/framework-implementation/33-artifact-input-proposal.md)),
  tracked by tickets
  [54](../../.scratch/framework-implementation/issues/54-received-artifact-ingress.md)
  (received-artifact ingress) and
  [55](../../.scratch/framework-implementation/issues/55-worker-artifact-input.md)
  (staged read-only input).
- Pre-acceptance `decisionMetadata` (`mediaType`, `sizeBytes`) is built by
  the requester's flow wiring, so it is part of the demonstrations below.
- Criteria 3–5 (three agents and two owners with decline/fallback, approval,
  disclosure, execution and validation; finite and standing goals; CLI/SDK
  parity with blocked/unverified/uncertain outcomes) depend on that seam and on
  real multi-owner deployments.
- No acceptance ID is claimed whole. Supported topologies (34), security (35),
  outages (36), hostile input and isolation (37), and workload gates remain
  separate.
