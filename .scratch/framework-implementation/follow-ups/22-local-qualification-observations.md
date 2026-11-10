# Ticket 22 qualification observations

All fixtures use synthetic identities/data. Original failures remain under
[the evidence directory](../evidence/22/); no GitHub Actions were used.

- `01-red.log`: the controller module initially does not exist.
- `03-linux.log`: the first real fixture denies access to `goal_watches`. Added
  explicit minimal runtime grants and readiness checks for new tables.
- `04-types.log`: the event lease deadline needed explicit `datetime` narrowing.
- `05-linux.log`: selecting the new evaluation's `-infinity` lease fails psycopg
  timestamp decoding. Its initial lease now uses the Unix epoch.
- `07-linux.log`: the fixture refuses admission at 80% disk use. Inspection found
  13.99 GB of reclaimable Docker build cache. `docker builder prune --force`
  reclaimed only unused cache (`08-vm-build-cache-cleanup.log`); running images,
  containers and retained evidence were preserved. No thresholds were weakened.
- `10-linux.log`: selecting `inbox.*` also exposed the pre-existing infinite lease.
  Event routing now selects only its needed receipt/principal/source/body columns.
- `11-linux.log`: all ten original new component cases pass before the final
  holder fence/review fixes. This is an intermediate source phase, not final proof.
- `13-linux-matrix.log`: the holder-fenced ten-case matrix passes. The new peer
  test then receives an IdP `IdentityDenied` for an ungranted owner scope, rather
  than the overly narrow expected `ServiceFault`. The assertion now recognises
  both valid denial boundaries; publisher receipt/schema/dedup checks had passed.
- `15-review-red.log`: the historical-session closure regression fails against
  `cf308ba`: closing an old prepared operation leaves its current copy open.
  The independent reviews also found an in-flight subgoal-check propagation race.
  `4956386` updates closure by operation ID and results by invocation ID, with
  explicit interleaving coverage. Unchanged rejected checks are not rerun until
  success; their pinned invocation remains retained, consistent with V5.
- `17-linux-final-matrix.log`: ten cases pass, then the additional allowance-cap
  case reaches the shared fixture's eight-pursued-goal limit while creating its
  helper root. The first correction (`d624ca0`) closed that root only after
  creation, so `19-linux-final.log` correctly reproduced the same refusal.
  The final fixture closes each case's active/blocked/suspended roots through
  owner list/cancel calls during teardown. This isolates cases while preserving
  durable records, cumulative usage and all production limits.

Final execution evidence is retained separately from these earlier phases.
The native full suite checks runtime `4956386`; later changes affect only the
Linux opt-in fixture body and teardown. The final Linux runs use that final
fixture source and the same installed runtime. Static reviews report zero residual findings on both axes.
These are local component observations, not release or reference-hardware evidence.

- `20-linux-final.log`: final isolated reassessment matrix passes all eleven.
  The regression run passes 32 cases, then the existing two-process delivery race
  exposes a bug in the historical `evidence/19/run-pytest.py`: its unguarded
  `pytest.main` reexecutes the full suite in spawned children. The first child is
  killed by the test's existing 20-second bound; the original failed XML is
  retained as `linux/22-regression.xml`.
- `21-runner-cleanup.log`: stopped only the identified recursive child and removed
  its seven explicitly identified orphan fixture containers. Pre-existing two-day
  services were preserved. The ticket-local `run-pytest.py` adds a `__main__` guard;
  the historical runner/evidence file is unchanged. Both review axes inspected
  this correction with no remaining findings.
- `22-linux-final-delivery-quality.log`: the failing race and five not-yet-run
  delivery nodes all pass under the guarded helper, using the same installed
  runtime, image, reference fixture configuration and real TLS database/identity
  services. `run-delivery-final.sh` records the exact selection and private
  credential session. Previously passing nodes were not needlessly repeated.
- `summarize-reports.py` preserves all three raw reports and records the latest
  outcome per class/name in `test-results.json`: 11 reassessment passes, 32 earlier
  regression passes and six follow-up passes give 49 distinct passing latest
  outcomes. The original regression failure is never replaced by a fabricated
  green XML report. Final full Linux quality/build/manifest checks are separate.
