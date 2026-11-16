# Ticket 31: authenticate each member's retained publication history

Status: five installed cases pass (115.92s); focused management assertion passes (24.93s).
Baseline `3e28974`, updated 2026-11-16. No schema or wire change.

The coordinator history audit prompted the corresponding membership check. After
actual approval SQL and daemon loss, the actual runtime role corrupts its pending
source-local terminal. Independent custody remains pending. The genuine committed
`b9ac054` runtime then suspends revision 3 and approves revision 4, producing real
independent terminals for both. Latest-only current status accepts approval 4
while the original approval 2 remains independently unresolved. The actual red
reproduces this in 21.01s; no signed history, authority or clock is manufactured.

The correction authenticates the affected member's entire retained relay history,
using a fixed query bounded by `MAX_CHANGES + 1`. More than 4,096 rows fails closed.
Each intent/terminal passes the existing protected-profile signature and exact
binding verifier, and every retained relay must have its terminal. New management
plans check this before reserving another independent intent and again during
owning-transaction validation after external I/O. Approved status, directory and
configuration-provider use require the same history check plus the existing exact
current after-record hash and state match. The row verifier is shared with exact
command lookup; no per-row SQL queries or external RPCs are introduced.

Explicit denial status, historical exact command replay and exact covered event
verification retain their prior semantics. Notifications still require a separate
live membership query before any grant; this slice does not turn them into
credentials. An invalid member's retained history is not silently discarded or
replaced by a newer valid revision. The per-member check adds bounded cryptographic
work; reference-host performance remains unqualified.

The five-case cohort passes in 115.92s, including initial suspension evidence,
actual custody outage, source exit/lost marker, corrupted marker and real pre-fix
history. A focused continuation of the history case also verifies that a new
management command is denied before any new independent intent is created; it
passes in 24.93s. The original four-case family stays covered by this
cohort rather than rerunning unrelated suites. Full native/Linux suites still run
at the whole-ticket end.

## Standards

Fresh independent review reports no documented breach or actionable smell. The
fixed query, shared row validator and bounded history verification follow
AGENTS.md security, resource-limit and explicit-control-flow requirements.

## Spec

Fresh independent review reports no actionable within-slice deviation. It confirms
that the history check runs before new plans, under the owning validation after
I/O, and before current approved-use guards. Missing complete capture baseline,
other scope families and restored fresh authority remain explicit.

Review totals: Standards 0; Spec 0. Native Ruff/format/strict mypy (369 files) and
import checks pass. Contract/document checks pass before commit.

## Reproduction and limits

Use `run-membership-history-linux.sh` with the installed current image and the
exact archived `b9ac054` image built as documented in `31-coordinator-receipts.md`.
Its tested digest is
`sha256:73316d3f2b2aaa7b11e6bf5e8c3f56353a4a1ee614813568620b611f30fd4e1a`.
Without `MYCELIAL_RECOVERY_PRE_RECEIPT_IMAGE`, the prior-runtime case skips and is
not reported as passed. The focused management run uses the same environment and
`test_pending_approval_denies_fresh_use_and_retries_exact_revision[invalid-history]`
node, writing `31-membership-history-management.xml`.

This is retained evidence integrity for one member, not a source completeness
proof, trusted baseline, complete revocation scope or positive restored work.
The protected SDK harness uses actual PostgreSQL/TLS and source/custody identities
but starts no IdP; it establishes no production OIDC, workload or release gate.
No hosted Actions were dispatched.

The original red XML contains pytest trailing spaces. Its exact bytes are retained
in the deterministic `.xml.raw.gz` companion; readable XML normalizes trailing
line whitespace only.
