# Ticket 23 independent review

Base: `9c681801afd903fd8701967e78be96a6176617f3` (integrated ticket 22).
Initial implementation: `4a64a29d1debb370ee799e5b6782cd24bde5f12d`.
Runtime correction: `a2e0ae5b7464f1dea30c88e1f4dbb413367688fd`.

The implement skill invoked code-review: separate fresh-context Standards and Spec
reviewers inspected the same fixed-base diff. Neither edited implementation files.

## Standards

Initial review: zero actionable findings. Sources: AGENTS.md, CONTRIBUTING.md,
docs/agents standards, GLOSSARY.md and project toolchain; no ADR directory exists.
The review included the skill's judgement-based Fowler smell baseline and excluded
tooling-enforced checks.

Update `a2e0ae5` against `4a64a29`, retaining the original base: zero actionable
Standards findings. Revision changes preserve observation consistency, delayed
responses retain newer durable state, and added tests exercise authenticated race
and recovery behavior. No substantive baseline smells identified.

## Spec

Initial review: zero actionable findings against ticket 23, approved specification,
contract/state proposal and versioned boundary documents. Terminal-failure
precedence, current owner/revision/evidence/deadline fences, separate lifecycle/stop
and effects, and installed compatibility scope match the approved slice.

Update `a2e0ae5`: zero actionable findings. Incrementing the task revision when
execution observation changes restores snapshot identity. Ignoring lower revisions
preserves newer stopping evidence; changed task core at an equal revision remains
an error. Neither behavior reopens terminal goals or weakens cancellation intent.
The delayed-read race and outage/restart cases cover relevant uncertainty boundaries.
Static review only: reviewers inspected tests, did not execute them.

## Final fixture review

Both reviewers additionally inspected `a5b465a`/`bfd29e0` (runtime unchanged from
`a2e0ae5`). Standards: zero actionable findings or substantive baseline smells.
Spec: zero actionable findings. The authenticated delayed-acceptance test covers
T10/G11 without cancelling valid work on suspension. Function-scoped authority
isolation preserves actual capacity accounting and does not invent requester
validation. This is static review, not integrated workload qualification.

## Durable-claim correction

Both reviewers inspected `b5b0081` after real Linux testing exposed an early
`not_sent` record retained after a dispatch claim. Standards: zero actionable
findings or substantive baseline smells. Spec: zero actionable findings. The
current local claim now supersedes an earlier absence of sending before owner
reads and stop decisions, preserving independently retained remote proof and
stop intent. The deterministic regression materializes the record before actual
allocation and drops a genuine accepted reply; suspension and cancellation are
separate parametrizations. No check result or remote decision is fabricated.
Static review only; execution results are retained separately.

Standards: 0 findings. Spec: 0 findings. No worst issue on either axis.

## Expiry fixture review

Both reviewers inspected fixture-only `87df3bc` (runtime still `b5b0081`).
Standards: zero findings; Spec: zero findings. Policy/method provisioning now
precedes goal submission. An explicit 30-second deadline and longer-running worker
exercise actual expiry without modifying the deadline, clock or production limits.
Static review only; no edits or test execution.

Both reviewers also inspected fixture-only `67dde90`: Standards 0, Spec 0.
The original expiry deadline is 90 seconds, worker duration 180 seconds and
expiry wait bounded at 100 seconds. This allows actual acceptance before expiry;
production deadline semantics, resource limits and clocks are unchanged.

Both reviewers inspected fixture-only `715dc17`: Standards 0, Spec 0. Cancellation
cases await confirmed cessation independently of completion; the actual delayed
snapshot remains bounded and cleanup releases it. Static review only.

## Distinct retry authorisation

Both reviewers inspected runtime `711777b`: Standards 0, Spec 0. An old attempt's
closure does not itself prohibit authorising a distinct retry after owner resume.
Current dispatch/lifecycle, plan, safety, policy, approval, deadline and budget
checks still apply. Original sends and request-unit allocation remain fenced.
The existing real plan-to-work test supplies the failing regression. Static review.
