# Ticket 13 independent review

Interim checkpoint: `0b697a5`, compared with merged ticket 12 at
`f2f3302dad2bb3f42e1faba331375ff93f481486` using
`git diff f2f3302dad2bb3f42e1faba331375ff93f481486...HEAD`.
These findings are open. Bounded fallback and final qualification are unfinished.
A fresh review of the final source is required before merge.

## Standards

Reviewer: fresh-context `review13_standards`, read-only.

- **P1, hard standard:** work admission does not fence coordinator ownership.
  `server.py:201–203` invokes work polling even when delivery lease acquisition
  failed, and `WorkStore.process` has no generation fence. Global storage locking
  prevents duplicate task inserts but does not establish leadership. AGENTS.md
  requires the security specification; O6 requires one fenced coordinator and
  forbids lost leadership from granting fresh authority.
- **P2, correctness:** the oldest four pending requests monopolize polling.
  Ungranted approvals and unavailable roots can starve later eligible requests.
  A fault from one request also aborts the remaining batch.
- **P2, correctness:** a recurrent delivery-maintenance fault skips all work
  admission because both operations share one exception boundary. Isolate their
  fault handling while preserving coordinator fencing.

No additional baseline smell judgments. The reviewer did not establish the cause
of the two-origin sender-approval runtime failure.

## Spec

Reviewer: fresh-context `review13_spec`, read-only.

- **P1:** the oldest-four scan starves later requests behind approval waits,
  contrary to T1 and A44. Rotate bounded admission polling.
- **P2:** contract selection during processing is outside the handler that
  persists structured declines. A contract removed or drained after receipt
  remains pending until expiry, contrary to A40's explicit contract-unavailable
  decline requirement.
- **P1, known unfinished:** an explicit decline immediately ends requester
  search, contrary to T1's bounded search for another eligible participant.

No additional scope creep. Transaction inspection found no deterministic nested
ordinary/control connection deadlock explaining the supplied runtime failure.

Interim totals: Standards 3 findings (worst P1); Spec 3 findings (worst P1).

## Review of 7dce985 (validation in progress)

Fresh-context Standards reviewer `final13_standards`: one P2, malformed
`inputDelivery` can cause raw errors or spend a unit before protocol validation.
Fresh-context Spec reviewer `final13_spec`: one P2, a retained inline-input copy
larger than 64 KiB is not fully charged during acceptance.
Both are being reproduced at the confirmed compatibility seam before their fixes.
No additional findings. These reports do not establish a final green review.

## Final review of feb4975

Fixed source: `feb497529219e591d16b696448e9a3bee7d1c34f`, base
`f2f3302dad2bb3f42e1faba331375ff93f481486`; command
`git diff f2f3302dad2bb3f42e1faba331375ff93f481486...HEAD`.
All seven implementation commits were included. Both agents had fresh contexts
and were read-only; they ran no tests or VM operations.

### Standards

Reviewer `final13b_standards`:

> 0 documented standards breaches; 0 actionable judgment smells.
> Reviewed security boundaries, fencing, resource accounting, contract validation,
> terminology, and documentation.

### Spec

Reviewer `final13b_spec`:

> 0 actionable findings within the stated ticket 13 scope.
> Validation evidence remains pending.

The existing protected allocation-observation seam remains available; production
stopping/report transport and execution/retry/planner/delegation adapters stay
with their later tickets. Root claims with unknown acceptance remain conservative.

Final totals: Standards **0**; Spec **0**. Full same-source local qualification is
recorded separately and must be green before publication/merge.

## Test-only follow-up at faa4841

`faa48417a2132a2a827717b50f3baf3f180f8008` changes only the legacy delivery
expectation for an unauthenticated work-message POST: 404 becomes 401 because
ticket 13 now implements the authenticated route. Runtime code is unchanged.
Both original fresh reviewers rechecked this exact delta read-only:

- Standards `final13b_standards`: prior report extends; **0** breaches or actionable smells.
- Spec `final13b_spec`: prior report extends; **0** findings, matching authentication order.

The affected delivery cohort is rerun. Earlier cohort inputs and the runtime wheel
are byte-identical, verified against the retained preceding source manifest.
