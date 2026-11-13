# Require independent signed evidence before leaving restore quarantine

The owner selected independently retained signed journals with operator-registered
authorities and monotonic completeness checkpoints. A backup signing key grants
no authority to attest current deletion, revocation, fencing or accounting state.
Journal custody and its latest accepted anchor remain outside the source database
and archive pool, so loss of either cannot erase evidence of an acknowledged
transition.

Covered mutations require an independently durable intent before source changes,
and a durable terminal receipt before success acknowledgement or dependent effects.
A timeout, absent restored row or expired lease cannot prove rollback, non-execution
or stopped work. Ambiguous outcomes retain obligations and quarantine the affected
authority. Accepted intents reserve terminal storage; exhaustion denies new work
without evicting unresolved evidence.

A signed contiguous journal is insufficient without qualified source capture
coverage and a trusted baseline. Fresh challenge-bound checkpoints, current
operator registration, monotonic anchors and complete covered history must agree.
Missing coverage or current evidence keeps restored authority quarantined. Current
identity, membership, original-owner permission and supervisor/external outcomes
require their own authenticated checks; journal evidence grants none of them.

The initial implementation provides isolated control inspection and custody
mechanics. Its checkpoints explicitly advertise no source coverage or reconciled
state. Eligible configuration rehydration and safe work require the subsequent
owning-boundary capture and reconciliation slices described in the ticket design.
