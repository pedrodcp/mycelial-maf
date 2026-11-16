# Ticket31 first supervisor return-to-pending capture review

Baseline: `5bf94da`; current bounded schema55 diff on
`codex/31-restore-continuation`. This review does not complete ticket31.

## Change

A distinct typed worker-return intent/observation preserves the existing signed
finish format and shares its stable per-job final-stop transaction. The plan pins
the original accepted request, deadline, launch/latest channel and source CAS.
Independent custody precedes source mutation. Actual stopping, channel revocation,
task advancement, one running/return release, conditional pending reservation and
immutable publication relay commit together. Elapsed original bounds create no
pending place. Authenticated signed publication gates acknowledgement, dependent
public task reads and aggregate capacity reuse. Schema55 extends the closed relay
kind set without adding privileges or including progress in restored authority.

The installed compatibility tracer runs a genuine worker to actual supervisor
exit, keeps the actual supervisor handle and conservatively projects only stopped
execution. It intentionally discards business completion/output. It invents no
process, authority, token, stopping observation or custody receipt. Fault observers
wrap genuine JournalClient operations. Source restart can publish the original
historical return without executing code or releasing capacity twice.

## Standards

Initial P2: the expiry case unconditionally expected a pending slot. Corrected
capsule/public capacity expectations are zero pending/running/return after original
deadline expiry and one pending otherwise. Fresh-context source review and focused
corrected-test re-review report zero remaining actionable findings. The reviewers
ran no tests/services and made no edits. Both axes also re-reviewed the final
start_custodian recovery correction and qualification claims, with no actionable
finding.

## Spec

The same expiry expectation was identified independently. The owner cancellation
race now explicitly asserts unconfirmed cancellation, unknown execution and full
running/return holds after the reserved source CAS becomes stale. Source/test
re-review reports zero remaining actionable findings. The observed seam supports
only the bounded claims, not complete lifecycle coverage or restored fresh work.

## Qualification

The actual missing-independent-record red fails131.51s; first green passes137.75s.
Final-runtime normal mode passes in an initial partial cohort whose expiry fixture
violated deadline ordering. The first corrected short acceptance window instead
meets a provider decline before worker setup. A separate real-API diagnostic shows
short requests near the acceptance cutoff; the exact internal decline site was not
traced. Its failed all-accepted assertion is diagnostic, not qualification.
Initial new expiry bounds30/35/45 seconds then pass actual original-deadline waiting;
no accepted deadline or permission is renewed. Expiry and conflicting-use cases
pass2/2 in281.56s. Replacement and a different finish both reject the reserved
return rather than create a competing final job outcome.

The first fault cohort fails at a mismatched fixture observer: SIGTERM already
removed the daemon, while the subsequent helper expects a live SIGSTOP process.
Removing that assertion keeps the real process-disappearance verification in
stop_custodian. A second run reaches actual outage503/old-channel403, then attempts a duplicate stop via restart_custodian; the recovery call now uses start_custodian. The corrected four-case cohort passes486.73s: actual custody outage/recovery, owner cancellation between intent and source CAS, and source exit before/after terminal publication. Original identity/intent/deadlines and one pending place survive without replay; the cancellation case retains unknown running/return holds. All three selected completion/trusted-stop checkpoint/scheduling compatibility cases pass350.17s. Schema55 disk loss passes15.55s: actual source database volume destroyed, independent intent retained, control RPO1.523419s/read-only RTO9.070732s, fresh work disabled. All seven new return cases pass on the final runtime across the preserved runs, including the normal case in the initial partial cohort. No wholly green initial cohort is claimed.
These failed runs are retained separately; they are not runtime passes.

Native suite239 passes/588 explicit integration skips (JUnit204.137s); catalogue
pairing passes1.72s. Ruff/format and strict mypy pass401 files; imports/contracts/
frozen lock pass. Native skips do not qualify the Linux-only behavior. Exact
commands, environment, fixture bounds, failures, artifacts and final results are
recorded in `../evidence/31/qualification.json`.

Other stopping/revocation paths, checkpoint continuation, other worker roles/
generations, broader owning capture, complete scopes, fenced baseline/latest-state
replay and positive live reconciled restored work remain pending. Checkpoints
still report empty coverage and no baseline/state root. No production OIDC,
reference-host sandbox/workload/release qualification, populated-v54 upgrade drill
or full-work recovery bound is claimed.
