# Ticket 31: authenticate retained file availability receipts

Status: four installed file cases pass (103.02s). Baseline `93d56c7`.
Updated 2026-11-16. No schema or wire change.

## Genuine boundary regression

The existing file-outage tracer now includes source-runtime corruption of its
pending local publication marker. A real advisory gate is reached only after
actual file fsync, rename and directory fsync. The custodian is stopped while
owning availability SQL is held, then released so availability and immutable
completion commit. The source reports failed independent publication and normal
manifest/read calls correctly report pending custody.

The runtime role then corrupts only the local terminal marker with copied intent
fields and an empty signature. Before correction, the owner reads the entire
60,416-byte private file with a verified digest despite independently pending
completion custody (genuine red, 17.46s). No custody record, key, permission or
clock is fabricated.

The corrected guard parses the existing bounded typed relay, authenticates both
saved receipt signatures against the protected actual-source profile, and checks
its deterministic file transaction, phases, matching transaction/binding and
increasing terminal sequence. It requires a retained completion and applies the
existing `validate_file_completion` to join the exact inputs, plan, intent hash,
content/metadata/artifact identities and real completion clock.

Artifact manifest/open paths reach this guard before returning metadata, opening
a file or allocating a stream; active readers retain the same repeated checks.
Verification is local and performs no custody RPC under source SQL locks. Required
cleanup remains separate. The corruption case checks read and manifest denial,
zero stream allocation, preserved real file entries, unchanged independent signed
prefix and the still-pending independent transaction.

## Standards

Fresh independent review: zero documented violations or actionable smells. It
confirms established signature/completion validators, explicit denial and local
verification without new custody I/O in the consumer gate.

## Spec

Fresh independent review: zero actionable within-slice findings. It confirms the
matching durable terminal barrier before manifest/stream access, retained exact
plan/completion binding and independent mandatory deletion behavior.

Review totals: Standards 0; Spec 0. Native Ruff/format/strict mypy (369 files) pass;
import and contract/document checks pass before commit.

## Reproduction and limits

Use `run-file-receipt-linux.sh` after frozen reinstall and rebuilding the existing
`mycelial-backup-compat:local` installed image with `tools.service_image.prepare_image`.
The four-case cohort covers precommit source loss before staging/copy, normal
live publication retry after actual custody outage, actual deadline expiry and
local removal while custody remains down, and malformed-marker access denial.

The red XML preserves exact original bytes in a deterministic `.xml.raw.gz`
companion; readable XML normalizes only pytest trailing whitespace.
This protected owner SDK/private-volume/TLS PostgreSQL compatibility harness does
not qualify production OIDC, encrypted-volume provisioning, power-loss durability,
reference-host workload or release behavior. Complete deletion coverage, source
baseline, positive restored work, live reconciliation and final ticket validation
remain pending; no hosted Actions were dispatched.
