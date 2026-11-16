# Ticket 31: authenticate retained allocation closure receipts

Baseline: `b750a90`; reviewed 2026-11-16. This correction remains a bounded
accounting receipt-integrity slice, not completion of ticket 31.

After actual first-window expiry, the real producer commits an unclaimed closure
and exits before independent terminal publication. A local marker changed through
its actual runtime role previously permitted a second allocation acknowledgement
under the one-slot limit, while independent closure custody stayed pending
(red 81.29s). The test changes neither clocks nor allocation history to create the
closure. Original usage remains spent; expiry does not become an inferred
provider rejection or refunded unit.

The closure guard now authenticates both retained receipt signatures and verifies
the exact capsule, deterministic transaction identity and existing typed receipt
pair/phase/sequence rules. It checks the entire retained per-goal closure history
within `MAX_CLOSURES + 1`, using one query and one protected profile load. Single
relay loads share the same parser. No custody RPC runs while SQL locks are held.

## Standards

No documented breaches or actionable smells found. The correction reuses
`TransactionState` and `verify_append_receipt`, validates exact identities and
bindings, bounds historical verification, and exercises real expiry and actual
runtime-role marker mutation while preserving independent evidence and counters.
The reviewer independently confirmed scoped formatting, lint and diff hygiene.

## Spec

No missing slice requirements, scope creep or apparent implementation errors
found. All retained closures are authenticated before existing admission and
returned-allocation paths trust released capacity. Typed validation enforces
matching intent/commit phases, authority/stream/epoch/transaction/binding and
increasing sequence. Additional checks bind the exact closure and deterministic
allocation identity. The immutable v0040 trigger already pins allocation, goal,
transaction, capsule and intent, and prevents replacing an existing terminal.

Review totals: Standards 0; Spec 0. Reviewers inspected source and assertions;
installed test execution is recorded separately in the qualification evidence.

## Reproduction and limits

The four-case installed cohort passes (280.02s). Its exact runner is
`../evidence/31/run-allocation-closure-receipt-linux.sh`. It runs the issuance safe
denial, observation denial, closure denial and legitimate elapsed-allocation reuse
against the rebuilt installed image
`sha256:f468e627353bdfe2f6b7debd251a94307109ea84d77ffe944206dfd82525917e`.
Native goals/planning/catalogue checks pass (10 cases, 1.55s), as do Ruff,
strict mypy (371 files), imports and contracts. The full native suite and required
localhost-access reruns are retained with the immediately preceding observation
slice. Exact current installed results and build commands are recorded in
`../evidence/31/qualification.json`.

This uses the agreed installed SDK seam with TLS PostgreSQL, actual live
membership, independent custody and source/custodian process boundaries.
It establishes no complete accounting scope, trusted baseline, fresh restored
work, production OIDC, reference-host performance, sandbox/workload or release
qualification. Broader source capture and live recovery reconciliation remain
pending. No hosted Actions were dispatched.
