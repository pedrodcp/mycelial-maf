# Reference applications

Ticket [33](../../.scratch/framework-implementation/issues/33-reference-application-examples.md)
ships the Q7 `profile.csv` and `checksum.bytes` applications in
[`examples/reference_apps/`](../../examples/reference_apps/), outside the
`mycelial` package. Contracts, provider scripts, independent validators, finite
and standing goal examples use the same general-purpose collaboration interfaces.
The wheel still packages only `src/mycelial`; a test enforces that boundary.

The executable cross-owner example is the explicitly installed Linux compatibility
harness below. Its three agent services run on one host. The checksum owner controls
its own management issuer, PostgreSQL cluster, certificate authority and artifact
volume. The other two owners share an issuer and a cluster, with separate database
roles, service identities and artifact volumes. It does not qualify separate hosts (the
[two-host guide](two-hosts.md) does that),
restricted artifact staging, default resource/deadline performance or release
readiness.

## Modules

| Module | Role | Imports |
| --- | --- | --- |
| `contracts.py` | Loads [reference-applications.json](../contracts/v1/reference-applications.json) and re-identifies each publication with `CapabilityDefinition.from_publication`. A changed schema or bound is refused instead of being published under the old digest. | public SDK |
| `csv_profile.py` | Provider logic for `profile.csv` v1: `profile_csv(data, max_rows=, max_columns=, max_input_bytes=)` | stdlib only |
| `byte_checksum.py` | Provider logic for `checksum.bytes` v1: `checksum_chunks(chunks, max_bytes=)` and `checksum_file(path)` | stdlib only |
| `profile_validator.py` | Requester `result_validator` for profile results | stdlib; `mycelial.worker_channel` in `main` |
| `checksum_validator.py` | Requester `result_validator` for checksum results | stdlib; `mycelial.worker_channel` in `main` |
| `workflow.py` | Installs requester checks, builds independent finite/standing method steps, consumes exact pinned validation bindings | public SDK / installed compatibility interfaces |
| `goal_check.py`, `monitor_check.py` | Bounded goal checks of registered validation or synthetic health facts | job channel |
| `probes.py` | Synthetic incident DAG, approval policy and versioned inventory reservation fixture | public planner/policy interfaces; no external actions |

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
requester sees the fixed `worker_failed` outcome. A restricted
worker reads its input in the same way ([guide](restricted-workers.md#received-artifact-input)),
but this example runs only trusted workers.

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

## Running the cross-owner example

On the existing local Linux compatibility host, install the frozen toolchain and
build the service image from this checkout:

```sh
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket33-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket33-compat:local \
MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2 \
MYCELIAL_REFERENCE_INTEGRATION=1 MYCELIAL_WORK_INTEGRATION=1 \
.venv/bin/python -m pytest tests/integration/test_reference_collaboration.py \
  -q -s --tb=short --no-showlocals -o faulthandler_timeout=240
```

This profile explicitly selects a 512 MiB disposable database, two CPUs per
agent, 120 s acceptance, 150 s input delivery, 480 s completion, three candidates
and a 10 s planner budget. These are component-test allowances. Fixed deadlines,
original collection clocks, cumulative request spending and owner approvals
remain enforced; retries and process restarts do not refresh them.

The fixture provisions the exact immutable reference providers:

| Agent | Owner | Role |
| --- | --- | --- |
| `…0402` | A | Requester, original synthetic inputs, root budgets and requester validators |
| `…0501` | B | Exact pinned `profile.csv` v1 |
| `…0502` | C | Exact pinned `checksum.bytes` v1; separately identified profile candidate that declines |

Owner C is separately controlled. The run first shows the boundary:

- **Two issuers.** The network's issuer signs the network and peer tokens of all agents.
  Owner C trusts it for the peer audience only, and its own issuer for owner management.
  Each control listener refuses the sign-in of each other owner, and of the network
  administrator, with `unauthenticated`.
- **Two clusters.** A login of one cluster, also the operator's, does not open the other.
- **Two certificate authorities.** An agent reaches owner C only if its `peer_ca_file`
  contains the certificates of both authorities. The network service needs the same file as
  the `caFile` of its publisher profile. Without it, the connection fails.

The declining publication has its own canonical contract digest. It never
replaces either pinned Q7 publication. The finite method explicitly permits
bounded profile discovery for fallback; its actual accepted contract and both
validation bindings must match the pinned reference identities.

```text
independent plan steps: profile, checksum
  → discover profile candidate → decline → next provider → owner approval
  → accepted task → disclose artifact bytes → installed handler
  → owner-authorised result export → original-authority claims → HTTPS result return
  → requester custody (control consent false) → explicit owner consent
  → pin both exact validators/criteria/results → execute both checks
  → finite satisfaction only after both pinned checks pass
```

The method enables owner-approved inline delivery of the small synthetic artifact
references. Its decision metadata contains only media type and size. Actual
artifact bytes are withheld until acceptance and pass the disclosure broker's
fresh guard before every chunk. Receipt, acceptance, execution, schema checking,
application validation and goal satisfaction remain separate records.

The requester installs its scripts with
`workflow.write_requester_catalog(absolute_private_directory)`, registers and
activates each handler, and uses `workflow.goal_definitions(check_ref, ...)` for
its owner-approved type and method. A requester-only service uses an explicit
empty work-contract profile (`{"version":1,"capabilities":[]}`), alongside its
worker catalog and private artifact/staging directories.

The harness calls the installed `PlanningStore.prepare_step` / `dispatch`,
`WorkRequester`, `send_task_input`, `export_task_result`, `ReceivedResults`,
`ValidationStore.pin` / `execute` and `ReferenceEvidence` seams. See
[`reference_flow.py`](../../tests/integration/reference_flow.py) for the actual
operator wiring. No remote response chooses a URL, code, owner credential or
trusted evidence adapter. The requester never receives provider owner credentials.

`ReferenceEvidence` binds both settled reference results before validators run.
It consumes the exact immutable validation IDs and binding digests on every goal
check. Pending, rejected, absent or unverified checks cannot produce achievement;
changing criteria/check identity requires explicit new dependent wiring. Fresh
`ReceivedResults.permission` observations fence all original authorities before
consuming returned content; an observation older than five seconds is refused.
The installed harness's `ReferenceClaims` refreshes the two results independently
outside SQL transactions throughout decision execution, schedules from the
observation's start, and awaits fresh snapshots before spending a check attempt.
It enables this result-consumption guard only after both independent tasks have
returned; their request/transfer/execution guards remain separate. Its local transaction
guards consume only current snapshots; a failed refresh denies consumption.

The standing monitor uses a separately registered synthetic observer. Its event
contains only a `changed` hint, never a health value or management authority.
Authenticated events and real periodic checks consult the registered observation;
replayed events, controller restart and explicit suspension preserve cumulative
request/revision usage. No renewal policy is installed. The example deliberately
issues one request unit without sending its request, demonstrating that issuance,
acceptance, execution and renewal are separate facts.

## CLI and SDK inspection; commands and waits

The owner's existing CLI reads the same HTTPS records as `GoalClient`,
`ValidationClient` and `WorkerClient`:

```sh
mycelial goal show --profile owner.json --url "$REQUESTER_CONTROL" \
  --agent-id "$REQUESTER_AGENT" --goal-id "$GOAL_ID" --json
mycelial goal work --profile owner.json --url "$REQUESTER_CONTROL" \
  --agent-id "$REQUESTER_AGENT" --goal-id "$GOAL_ID" --json
mycelial validation show --profile owner.json --url "$REQUESTER_CONTROL" \
  --agent-id "$REQUESTER_AGENT" --validation-id "$VALIDATION_ID" --json
mycelial task show --profile provider-owner.json --url "$PROVIDER_CONTROL" \
  --agent-id "$PROVIDER_AGENT" --task-id "$TASK_ID" --json
```

The harness verifies the CLI dispatch adapters against their real authenticated
SDK clients. Native human login/MFA/keychain setup remains the
[human-login workflow](human-login.md); the harness does not replace it.

- **Blocked:** inspect the goal's blockers and satisfaction evidence. A completed
  provider task alone cannot clear a missing or unsuccessful requester check.
- **Unverified:** provider execution and schema conformance may pass while a
  validation with no suitable validator remains `unverified` / `no_validator`.
- **Uncertain:** retain request, operation, unit and completion identities. Poll
  the existing decision/task and reconcile it; do not manufacture another request
  or declare non-execution because a reply or wait timed out. Explicit declines
  permit bounded fallback; uncertainty does not.
- **Commands:** save a command's ID, exact body and expected revision before
  sending. After a lost reply, resend that same command or inspect its outcome;
  SDK retries obtain fresh proofs while preserving business identity. An explicit
  suspend/grant/cancel is never implied by polling. Suspension and cancellation
  outcomes remain separate from confirmation that outstanding tasks stopped.

## Synthetic design probes

```sh
.venv/bin/python -m examples.reference_apps.probes
```

This local CLI expands an incident `gather → mitigate → verify` method, evaluates
an actual `require_approval` policy for the disruptive step, and exercises an
in-memory authoritative inventory adapter. Inventory reservations bind command
ID, expected version and quantity: exact replay returns the original receipt;
stale versions and changed intent fail without another stock decrement. The
inventory method is `read → reserve → confirm`. Both use application-validated
dependency edges. No emergency, device, warehouse or production action is sent.
These are design probes, not installed production integrations.

This example with restricted workers, separate-owner topology qualification (34), broad
security/outage/isolation gates (35–37), workload/soak (38–39), recovery capture and
release evidence remain independent. No whole acceptance ID is established by
this component example. Exact final commands, configuration, results, failures
and skips are recorded in the ticket/PR evidence.
