# Ticket 31: first-original collection slice review

Compared the frozen first-collection source and installed compatibility tracer
against base `8601f51`. The resulting implementation is committed as `f695300`.
This is a slice review, not the required final whole-ticket review.

## Standards

Independent review reported zero actionable findings in the initial fourteen-file
source/test slice. No reviewer ran the VM.

## Spec

Independent review reported zero actionable findings in the same slice, checking
policy revision/ABA fencing, source/profile binding, pending-publication access
denial, immutable first clocks/digests, and historical signed-wire compatibility.

A later two-file integration fix reuses an exact completed first-collection
obligation during expiry publication. Separate read-only review reported zero
actionable findings: actual authority/profile and current producer ownership are
checked, the full obligation binding must match, the custodian revalidates the
original terminal, pending/changed obligations fall back to observation, and no
SQL lock spans custody I/O.

## Validation and limits

The first-collection precommit crash tracer initially failed because no durable
collection plan existed (10.85s), then passed (18.12s). Combined expiry regressions
exposed duplicate obligations; the unchanged assertions then passed with the
terminal-reuse correction: four installed Linux cases in 98.35s. Raw logs/XML and
exact run scripts are under `evidence/31/`. Native frozen-catalogue compatibility
passes (one case, 1.69s). Ruff, formatting and strict mypy pass (319 files including
the next, uncommitted accounting test fixture).

This proves first-original capture and its tested expiry interaction only.
Derived/task/file/floor capture, broader source transitions, completeness and
current recovery reconciliation remain pending. Empty advertised coverage and
quarantined restored work are intentional until those requirements are met.

Additional characterization of the existing guards passes on the frozen v37
installed image (one case, 23.83s): after the precommit crash, changed
classification is rejected with no journal mutation, and omitting the enrolled
profile is rejected before source content storage. The original pending plan
then completes through the unchanged retry path. No production guard was changed
for these assertions, so this is regression evidence rather than a new red/green
implementation cycle.
