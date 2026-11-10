# 22: Reassess goals from durable events

Type: task
Status: ready-for-agent
Blocked by: 21
Milestone: M4
Execution: Implemented and independently reviewed on `codex/22-event-driven-reassessment`; PR publication is the stopping point.
Updated: 2026-11-10

**What to build:** Authorised events and periodic checks reassess a goal through its current coordinated plan without duplicating triggered work or silently spending allowances.

## Acceptance criteria

- [x] Expose typed owner/peer event publication with exact source/type scopes and durable source-event deduplication; event authority cannot become goal/policy-management authority.
- [x] Retain individual events and recover pending evaluation after restart while coalescing only scheduling wakeups for the same goal.
- [x] Serialise evaluation/revision against the goal, charge only actual revision attempts and preserve accepted tasks/contracts and cumulative work limits.
- [x] Do not issue work or charge revision allowance when a monitoring event changes no required work; repeated lost-ack delivery cannot create another event-triggered attempt.
- [x] Use bounded scheduled reassessment for relevant blockers; events grant no permission and cannot resume explicit suspension or reopen terminal goals.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A21, A22, A26, A27, A46. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M4: Goals and events](../../framework/issues/05-goals-and-events.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-10: PR #22 is merged at `38a1e8f`. Claimed from current develop. User authorises recommended event-ingress and installed controller/planning seams, with `origin/develop` as review base. Preserve event evidence, accepted/uncertain work, and cumulative accounting; stop at PR creation.

- 2026-11-10: Runtime `4956386` implements exact registered owner/peer ingress,
  durable receipt-to-evaluation associations, bounded scheduled checks and
  holder-fenced single-attempt reassessment. Both independent reviews report
  zero residual findings through test-only follow-up `9117533`.
- 2026-11-10: Original integration failures remain in evidence. Owner/API teardown
  now closes each case's roots rather than weakening the eight-pursued-goal limit.
  Native full quality passes 220 tests with 271 explicit opt-in skips; final
  Linux component/regression/quality execution is complete (49 distinct cases, full quality, builds and matching manifests).

## Answer

Implemented at runtime `4956386`, with final Linux fixture source `9117533`, from
integrated ticket 21 / PR #22 (`38a1e8f`). The
[event reassessment profile](../../../docs/contracts/v1/event-reassessment.md)
records the explicitly installed boundary and remaining production adapters.

- Exact registered principal/source/type/version grants authorise typed owner and
  peer publication. Peer HTTP/SDK calls require DPoP and current online membership;
  publisher authority cannot manage goals or policies.
- Individual events and association records survive restart. Pending wakeups for
  the same goal coalesce without discarding events or trusting occurrence times,
  source revisions or payload claims as current facts or permission.
- Current owner checks, goal lifecycle, planning activation and allowances share
  the existing serialisation fence. No-op monitoring checks spend no units.
  Revision attempts are persisted and charged before planning, at most once per
  evaluation, with stale-holder and crash recovery fences.
- Current plans remain active while candidates are computed. Prepared, accepted
  and uncertain operations retain exact contracts, identities, inputs, deadlines,
  reservation/check state and cumulative usage. Historical-session closure and
  in-flight check completion propagate across retained copies. Incompatible
  changes to started work fail closed; unchanged rejection is not repeatedly rerun.
- Owner-configured bounded periodic checks recover relevant blockers. Events and
  timers cannot resume explicit suspension, reopen terminal goals or reset usage.

Final component verification has passing latest outcomes for **49 distinct real Linux cases** across retained reports. Native and Linux full quality each pass **220 tests / 271 explicit opt-in skips**. Frozen lock, format/lint, strict types, imports/contracts, builds, matching wheels and **122** matching installed source/resource entries pass. No Actions were used; both review axes have zero residual findings.

[PR evidence](../22-pr.md), [qualification](../evidence/22/qualification.json),
[acceptance mapping](../evidence/22/acceptance-mapping.json),
[independent review](../reviews/22-code-review.md) and
[original observations](../follow-ups/22-local-qualification-observations.md)
retain exact commands, source phases, original failures and remaining gates.

Production domain relevance/observation/controller adapters, root outcomes,
standing renewal, requester validator selection and full deployment/security/
workload/soak/release qualification remain pending. This is component evidence.
Stop at feature PR creation into `develop`; do not merge or claim ticket 23.
