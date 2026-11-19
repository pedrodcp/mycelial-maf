# 33: Ship both reference applications through public interfaces

Type: task
Status: ready-for-agent
Blocked by: 28, 31, 54, 55, 58, 59
Milestone: M6
Execution: Implemented and component-verified on codex/33-reference-applications (draft PR 42), including blockers 58 and 59. Pending integration; later qualification gates remain separate.
Updated: 2026-11-19

**What to build:** Developers can run the exact CSV-profiling and byte-checksum reference capabilities through the same general-purpose SDK/CLI collaboration flow.

## Acceptance criteria

- [x] Install the exact reference contracts/handlers with bounded artifact inputs and independent expected-output validators; keep CSV parsing and byte-checksum application behaviour outside the framework core.
- [x] Implement all specified CSV encoding/header/row/decimal/rounding and size rules, and checksum fixtures including empty content, using the approved immutable fixture identities.
- [x] Demonstrate three agents/two owners discovering, declining/falling back, obtaining required approval, disclosing after acceptance, executing and retrieving/validating results.
- [x] Show a finite goal with independent capability steps and both pinned validators, plus a standing goal responding to events/periodic checks without implicit budget resets.
- [x] CLI/SDK examples expose blocked, unverified and uncertain outcomes and safe command/wait behaviour; incident/inventory probes remain synthetic with no production actions.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A01, A03, A08, A09, A10, A14, A16, A83. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M6: API/CLI examples and qualification](../../framework/issues/07-qualification-and-private-preview.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-19: Continued draft PR #42 after merging ticket 55's final integration
  closeout (`484cd4e`). The user confirmed exact Q7 provider identities/digests
  and the existing public SDK/CLI/HTTPS plus installed planner/validator
  compatibility seams. The user also approved implementing the missing
  provenance-preserving result return as [59](59-peer-result-return.md), before
  closing this ticket. The declining provider publishes its own distinct contract.

- 2026-11-19: Continuation handoff (branch `codex/33-reference-applications`). Done: criterion 1 for the trusted-process profile; blocker 58 implemented (approved peer artifact routes, sender transport, service wiring; see its Answer). Remaining: criteria 3–7. Suggested next steps:
  1. Criterion 3: extend `tests/integration/test_artifact_transfer_postgres.py`'s harness (`work_environment` with `{"artifact_input": True, "acceptance": 120, "candidates": 3}`) to three agents and two owners: one provider declines (`provider_acceptance_fault` or a policy decline) and the requester falls back; require owner approval; transfer the input after acceptance with `ArtifactTransferClient`/`send_task_input`; run the installed reference handler; pin and run the independent validator (`examples/reference_apps/*_validator.py`, `ValidationStore.pin`).
  2. The pinned reference contracts name a fixed `providerAgentId`; the harness republishes the same body under its own provider (`artifact_input`). Decide with the user whether the demo must provision the exact pinned provider identity.
  3. Criterion 4: a finite goal with both capabilities as independent steps and both validators, plus a standing goal reacting to events/periodic checks without budget resets (see `docs/contracts/v1/standing-goals.md`, tickets 21–24 harnesses).
  4. Criterion 5: CLI/SDK examples (`examples/`) showing blocked, unverified and uncertain outcomes and safe command/wait behaviour; synthetic probes only.
  5. Criteria 6–7: public-surface denial/race/fault/restart cases and the quality pass; record evidence and an acceptance mapping.
  Local environment used: rootful Docker, CPython 3.14.7, uv 0.13.7, Temurin 21.0.13+9 on PATH, age v1.3.2, image `mycelial-backup-compat:local` via `tools.service_image`, `MYCELIAL_FIXTURE_AGENT_CPUS=2`, `MYCELIAL_FIXTURE_DATABASE_MEMORY=512m`. Known local-only failure: `test_cleanup_failure_does_not_replace_a_completed_outcome` when run as root.
- 2026-11-19: Criterion 1 implemented for the trusted-process profile on `codex/33-reference-applications`: handlers now receive validated request constraints (`JobChannel.constraints`); both module files install unchanged through `examples.reference_apps.catalog` and run end to end on genuine task-bound received artifacts. Restricted execution stays with 56. Criteria 3–5 need artifacts to cross between agent services, which has no transport or service wiring; user chose to build it first as [58](58-peer-artifact-transfer.md).

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
- 2026-11-18: Claimed after 28 and 31 (and 32) landed. The user asked to proceed with recommended defaults; implemented the reference-logic/validator slice and recorded the artifact-input gap below instead of choosing a framework design.

## Answer

Reference-application slice: [guide](../../../docs/toolchain/reference-applications.md),
code in `examples/reference_apps/`, tests in `tests/test_reference_apps.py`.

- **Contracts:** both publications are re-identified through the public
  `CapabilityDefinition.from_publication`. A tampered bound is refused.
- **`profile.csv`:** the Q7 CSV rules, plus two documented interpretations (`header_too_long` from the output schema's 128-character bound; strict RFC 4180 rejection of a quote after leading spaces). Covered: encoding/BOM, LF/CRLF, strict quoting,
  header, rows, empty records, numeric syntax, 40-digit decimal, half-even,
  negative zero, bounds and tightening-only constraints. Fixed, value-free
  rejection codes.
- **`checksum.bytes`:** streaming SHA-256 and length, stopping at the bound,
  empty-content fixture, and refusal of non-regular local files.
- **Validators:** standalone `result_validator` scripts compare the result with
  pinned, independently derived expectations. Missing criteria are
  `unverified`. The scripts are run unchanged through
  `WorkerCatalog` → `DecisionRunner`, including withdrawn authority.
- **Core boundary:** a test asserts that `src/mycelial` has no CSV, `examples`
  or reference-capability references. Only `src/mycelial` is packaged.

### Historical artifact-input gap

Both contracts take an `artifactRef` input, but workers receive only bounded
JSON task input; the job channel cannot read referenced artifact bytes, and
`OriginStore.load` refuses file-backed objects. Installing provider handlers
(rest of criterion 1) and the multi-agent demonstrations (criteria 3–5) need
an authority-checked worker artifact-input stream in the framework. On 2026-11-18 the user chose staged read-only input ([proposal](../33-artifact-input-proposal.md)),
tracked by [54](54-received-artifact-ingress.md) and [55](55-worker-artifact-input.md).
Both now integrate the trusted-process path. Draft PR #42 adds peer transport
58 and the separately approved bounded result-return path 59. Restricted
artifact staging remains with 56.

### Original logic-slice acceptance mapping (historical)

| ID | Evidence | Remaining |
| --- | --- | --- |
| A14 | `test_installed_validator_scripts_run_through_the_decision_runtime`, `test_validators_without_pinned_criteria_are_unverified` | end-to-end pinned validation of real provider results |
| A16 | `test_framework_core_carries_no_reference_application_behaviour`; checksum logic built only on public SDK | second capability running through live collaboration |
| A83 | fixture, rule and validator tests | SDK/CLI across separately controlled owners |
| A01, A03, A08, A09, A10 | none in this slice | criteria 3–5 |

No whole acceptance ID or later gate is declared passed.
- 2026-11-18: User decided the artifact-input design (Option A, budgets, task-deadline lifetime) and approved tickets 54 and 55. Ticket 33 is now blocked by both.

### Completed continuation, 2026-11-19

Runtime source `0a81405` completes this ticket and approved blockers 58/59 in
draft [PR #42](https://github.com/pedrodcp/mycelial-maf/pull/42). Historical
partial-slice/handoff notes above retain their original scope.

The exact Q7 providers/digests run across three HTTPS services and two owners.
The distinct declining publication triggers bounded fallback, other-owner
approval is consumed once, and guarded input follows acceptance. Provider-owner
export and authenticated result return preserve both original owners and earlier
expiry. Custody defaults to no control consent. Explicit owner consent precedes
the exact pinned result/contract/criteria/validator bindings; achievement requires
both independent passes. Missing validation remains unverified and blocked.

The standing monitor uses a registered finite signal and a separately registered
synthetic observer. Event replay, periodic checks, controller restart and
suspension preserve cumulative spending without renewal. Actual requester
service restart preserves finite outcomes/budgets and CLI/SDK inspection parity.
Incident/inventory probes remain synthetic with no production actions.

Native/default Linux quality each passes **448 tests / 674 explicit skips**;
**44 distinct Linux component cases** pass. Both review axes finish with zero
findings after transport-boundary and retention-clock corrections.
[Exact commands and original observations](../evidence/33/INDEX.md),
[qualification](../evidence/33/qualification.json),
[acceptance contribution mapping](../evidence/33/acceptance-mapping.md) and
[separate review reports](../reviews/33-code-review.md) retain the explicit
512 MiB / two-CPU-per-agent / larger-deadline compatibility profile.
No Actions ran. Default performance, restricted staging 56, qualification 34–40
and uncovered recovery 41–50 remain separate. The PR stays a draft, unmerged.
