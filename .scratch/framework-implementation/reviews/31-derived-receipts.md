# Ticket 31: authenticate retained derived-collection receipts

Status: installed four-case cohort passes (68.71s). Baseline `f9caa6d`.
Updated 2026-11-16. No schema or wire change.

The owner-read malformed-marker tracer now includes a genuinely captured original
parent and an actual derived child. After child SQL, the real source exits before
its custody commit RPC. The child read first denies pending publication. Its
actual runtime role corrupts only the disposable local terminal marker, while
independent custody remains pending. The pre-fix owner read nevertheless returns
the child's private bytes (genuine red, 17.39s).

The correction loads the existing typed derived relay instead of trusting a
non-NULL flag. Its parser checks the content/plan binding, phases, receipt pairing
and sequence; the guard authenticates both receipt signatures against the
protected actual-source profile and requires the deterministic authority/derived
content transaction. No custody RPC is added under source SQL locks. Legacy
behavior and mandatory local expiry/removal remain separate.

The existing parent loader reaches the authenticated original-content guard, so
source ancestry still requires real readable, authorized parent content. Metadata,
original clocks and inherited lifetime handling remain unchanged. The shared owner
fixture chooses between exactly two fixed corruption target tables; received IDs
remain bound parameters. No custody record, signature, permission or clock is
manufactured. This is the established protected SDK compatibility seam, not
production OIDC qualification.

## Standards

Fresh independent review reports zero documented violations or actionable
heuristic findings. It confirms established typed security mechanisms, meaningful
owner-read behavior and the fixture's closed SQL identifier selection.

## Spec

Fresh independent review reports zero actionable within-slice findings. It
confirms authentication before private payload resolution, existing parent and
inherited-expiry guards, matching terminal custody and unchanged required cleanup.

Review totals: Standards 0; Spec 0. Native Ruff/format/strict mypy (369 files) pass;
import and contract/document checks pass before commit.

## Reproduction and limits

Use `run-derived-receipt-linux.sh` with the existing installed local Linux service
image after frozen reinstall and `tools.service_image.prepare_image` rebuild.
It runs original/derived malformed-marker cases and both real first-plan
precommit-loss/retry cases, including inherited source expiry. No unrelated full
suite is repeated; full suites remain scheduled for the full ticket end.

The red XML's exact original bytes are retained in a deterministic `.xml.raw.gz`
companion; the readable copy normalizes only pytest trailing whitespace.
Other content/publication families, complete deletion capture, trusted baseline,
live reconciliation, final drill and whole-ticket validation remain pending.
No source scope coverage, restored fresh authority, reference-host workload or
release qualification is inferred from local component evidence.
