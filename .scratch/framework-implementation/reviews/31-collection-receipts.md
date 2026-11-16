# Ticket 31: authenticate retained original-collection receipts

Status: two installed collection cases pass (34.04s); affected expiry cohort passes (3 cases, 69.14s).
Baseline `bf781eb`, updated 2026-11-16. No schema or wire change.

## Boundary and genuine regression

Original collection's read barrier used only a non-NULL terminal marker. The new
installed owner SDK regression exits the actual source after owning SQL but before
sending its custody commit. Its first collection intent remains independently
pending and the owner read initially correctly reports pending publication. The
actual runtime SQL role then corrupts only disposable source-local progress with
copied intent bindings and an empty terminal signature. Before the correction,
the owner read returns the actual private payload despite missing independent
terminal custody (genuine red, 15.25s).

The correction loads the existing bounded typed relay, authenticates both saved
receipt signatures against the independently protected actual-source profile,
and requires the deterministic authority/content transaction, plan transition
binding, receipt phases, matching terminal transaction/binding and increasing
sequence. The content guard runs before private payload selection. No network
RPC occurs under SQL locks. Legacy content receives no invented capture proof.

Registration replay still contacts actual custody and requires the persisted
terminal to match; the separate removal publisher also revalidates custody before
reusing a completed first collection obligation. Required local expiry/removal
never calls this content-use guard. The affected expiry suite passes normal, unavailable and paused-custodian
cases (3 cases, 69.14s).

The two-case collection cohort passes in 34.04s, including the original actual
precommit source-loss/retry case and the new malformed-marker read denial. The
source exits at the external journal-call boundary, not a fabricated transaction
result. Custody records, keys, permissions and clocks remain untouched. The
harness uses real TLS PostgreSQL roles and operator-registered owner scopes but
starts no IdP, so this is not production OIDC qualification.

## Standards

Fresh independent review: zero documented violations or actionable smells. It
confirms reuse of established typed receipt/security mechanisms, explicit flow
and a meaningful installed owner-read boundary test.

## Spec

Fresh independent review: zero actionable within-slice findings. It confirms the
guard runs before private content is selected, both receipt signatures and exact
bindings are checked, and mandatory deletion remains separate. This satisfies
the matching durable terminal requirement without claiming complete deletion
capture, a baseline, rehydration or restored authority.

Review totals: Standards 0; Spec 0. Native Ruff, format, strict mypy (369 files) and
import checks pass. Contract/document verification passes before commit.

## Reproduction and limits

After syncing current source into the existing local Linux checkout, use the
frozen `uv sync --frozen --offline --all-groups --no-editable --no-build-isolation
--reinstall-package mycelial-maf`, build `mycelial-backup-compat:local` with
`tools.service_image.prepare_image`, then run `run-collection-receipt-linux.sh`.
Expiry uses the same installed image with
`MYCELIAL_RECOVERY_DELETION_INTEGRATION=1 .venv/bin/python -m pytest
tests/integration/test_recovery_deletion_postgres.py -v --tb=short --no-showlocals
--junitxml=/tmp/31-collection-receipt-expiry.xml`.

The other content families, capture-scope completeness, source baseline, current
live reconciliation, final drill and whole-ticket validation remain pending.
This local Linux component evidence establishes no reference-host workload or
release gate; no hosted Actions were dispatched.

The red XML retains exact original bytes in a deterministic `.xml.raw.gz`
companion. Its readable copy normalizes only pytest trailing line whitespace.
