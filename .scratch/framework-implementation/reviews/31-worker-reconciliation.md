# Ticket31 trusted interrupted-job stopping capture

Baseline: `adffecf`, bounded schema56 diff on `codex/31-restore-continuation`.
Full ticket31 remains incomplete.

## Change

Installed ExecutionRecovery.reconcile_stopped now independently captures actual
stopping for the original lost job and already revoked latest channel. The plan
pins original launch/session/request/deadlines and the exact source CAS. A separate
normalized active-session digest authenticates its historical parent; it never
reactivates the source channel. The source retains its first revocation clock.

Independent intent precedes SQL. The source repeats its current coordinator fence
and exact original-job/request/task checks, then atomically records trusted stop,
transfers one running/return reservation conditionally back to pending, confirms
only eligible cancellation, creates a fixed conservative recovery decision and
retains an immutable relay. Signed terminal publication precedes acknowledgement,
public stopping views and aggregate capacity reuse. Exact already-committed retries
publish the same history without another decision, stop or release. The decision
remains wait_for_evidence with unknown safety basis; it grants no continuation.
Schema56 only extends the relay's closed kind set and excludes source progress
from restored authority. It adds no database privileges or payload to custody.

## Standards

Fresh-context read-only review finds zero documented-standard violations. Two
optional heuristic observations are accepted tradeoffs: a small local three-way
StopProposal/bool/None flow and explicit construction of common immutable stop
facts. Keeping those bindings visible avoids changing frozen signed layouts or
introducing a broader helper during the security change. The response correction
and actual expanded seven-case tests/fixture were separately re-reviewed, with
zero actionable findings. Reviewers ran no tests/services and made no edits.

## Spec

Initial P2: losing a real reserve reply left a durable first intent while retry
regenerated observedAt, stopEvidenceId and recoveryDecisionId under the same
transaction. Actual lost-reply fault reproduces journal_conflict409 in107.26s.

The correction returns a closed ReservedWorkerReconciledStop containing the exact
first plan and authentic receipt. It matches every source/request/outcome binding;
only the first observer's generated identities, observation time and observer
metadata are excluded from retry matching. Those original historical facts remain
in the retained plan. Source mutation separately requires the current coordinator
fence and repeats exact source facts. Changed source remains denied with holds
preserved. Original producer/service/key ownership and receipt signatures remain
required. The real lost-reply green passes119.49s, retaining the identical intent
receipt. Source/correction/expanded-test re-reviews report no remaining actionable
Spec finding.

## Qualification

The genuine missing-capture red fails108.71s after actual worker exit, interruption
and acknowledged reconciliation. The first candidate instead meets503 because a
closed intent-validation tuple omitted the new type. Adding only that registration
makes the original tracer pass114.70s. This failure is preserved separately.

The fixed final runtime image is recorded in qualification.json. Its seven-case
Linux cohort passes819.62s: normal, actual lost reserve reply, original deadline
expiry with initial30/35/45 bounds, real custody termination/publication recovery,
owner cancellation between intent/source CAS, and actual source exit before/after
independent terminal. It uses the pre-agreed public SDKs and installed supervisor
seam. A genuine completed invocation supplies its real supervisor handle; only
stopping is retained and business completion/output is discarded. No authority,
process handle, receipt or deadline is fabricated or renewed.

Native suite239 passes/590 explicit integration skips (JUnit176.944s). Five new
Linux-only cases were added after native collection; separate final native
collection explicitly skips all seven cases (1.44s). Catalogue pairing passes
1.43s. Ruff/format, strict mypy404, import/contracts/frozen-lock checks pass. All three selected return/restart/cancellation compatibility cases pass355.30s.
Schema56 disk loss passes14.99s: actual primary volume destruction, independent
intent preserved, control RPO1.381711s/read-only RTO8.803763s, fresh work disabled.
These are local component measurements and establish no reference-host or complete
recovery scope. Source implementation is committed as a8b81a0; this follow-up
records final component evidence.

Before another build, VM disk use reached79%. Only eight pinned unused, immutable,
reclaimable, unshared framework pip-install build-cache records last used9–10hours
ago were removed, reducing use to75%. All images, containers, volumes and data
were preserved. The exact verification/prune script and log are retained.

Mandatory interruption/revocation capture, checkpoint state/continuation, other
roles/generations, broader owning capture, complete scopes, fenced baseline/latest
replay and positive live reconciled restored work remain pending. This slice does
not qualify a populated-v55 upgrade, genuine never-started variant, new-coordinator
pre-SQL crash recovery, source-CAS rebase/definite-abort protocol, production OIDC,
reference-host sandbox/workload/release or a full-work recovery bound. Exact
commands, environment, raw hashes, failures and passes are recorded in
`../evidence/31/qualification.json` and `../evidence/31/run-worker-reconcile-linux.sh`.
