# Ticket 31: authenticate retained broker claim receipts

Status: malformed-marker acknowledgement denial passes (74.45s); valid claim
compatibility passes (2 cases, 136.53s). Baseline `8625eca`, updated 2026-11-16.
No schema or wire change.

## Genuine acknowledgement regression

The real protected broker source exits after its spent claim SQL but before its
terminal custody RPC. Independent custody retains a pending claim; the real HTTPS
destination has received no effect. The actual runtime role corrupts only its
local terminal marker, using copied intent fields and an empty signature.
An exact `execute` retry previously returned successful uncertain status with no
receipt despite missing independent terminal custody (genuine red, 74.07s).
This demonstrates an invalid execution-call acknowledgement, not a repeated or
performed HTTPS effect. The explicit destination remains unchanged throughout.

The shared `_published_claim` now parses the bounded typed policy-allowed or
owner-approved capsule and receipt pair, authenticates both signatures under the
protected actual-source profile, and checks the exact action ID, stored capsule
intent placeholder, deterministic transaction, transition binding, phases and
increasing terminal sequence. A non-NULL local marker cannot bypass independent
custody. The common action publication barrier uses this verifier, and the outcome
capture's prerequisite claim loader also authenticates the terminal before using
its record hash. Existing actual source-claim and consumed-grant checks remain.

The new installed regression passes (74.45s). Its independent transaction stays
pending, signed records remain unchanged, and no destination effect is performed
or repeated. Read-only uncertain inspection retains its existing nonauthorizing
path; this source review does not claim a new inspection runtime qualification.

## Standards

Fresh independent review: zero documented violations or actionable smells. It
confirms bounded typed validation, established signature verification and explicit
transaction/binding checks, while preserving spent-claim and consumed-grant checks.

## Spec

Fresh independent review: zero actionable within-slice findings. It confirms
claim intent-before-SQL and atomic claim/approval/relay ordering, terminal-before-
HTTPS/acknowledgement, shared prerequisite authentication and nonauthorizing
uncertain inspection. Other outcome receipt authentication remains the next slice.

Review totals: Standards 0; Spec 0. Native Ruff/format/strict mypy (370 files) and
import and contract/document checks pass before commit.

## Reproduction and limits

Use `run-action-claim-receipt-linux.sh` for the malformed-marker regression and
`run-action-claim-receipt-compatibility-linux.sh` for actual policy-allowed and
owner-approved HTTPS destination boundaries, after frozen reinstall and rebuilding
`mycelial-backup-compat:local` with the existing service-image helper.

The approved protected installed-context harness uses actual TLS PostgreSQL,
stored role/scope checks, live authenticated membership, signed custody and HTTPS.
The source has no custodian signing key or custody-storage access. No fake journal,
permission, clock, transaction result or transport outcome is supplied. The local
marker corruption is explicitly disposable test state. Production installed-worker
and OIDC/source-context qualification remain separate gates.

Exact red XML bytes are retained in deterministic `.xml.raw.gz`; readable XML
normalizes pytest trailing whitespace only. Complete action/other scope capture,
trusted baseline, live restored reconciliation, final disk-loss drill and full
whole-ticket validation remain pending. No reference-host workload/release gate
or restored fresh authority is inferred; no hosted Actions were dispatched.
