# Ticket 22 independent code review

Fixed base: `38a1e8f3ef74a5d1ec9a92353776c1fcca5fef58` (`develop`, integrated ticket 21).
Commands: `git diff 38a1e8f3ef74a5d1ec9a92353776c1fcca5fef58...HEAD` and
`git log 38a1e8f3ef74a5d1ec9a92353776c1fcca5fef58..HEAD --oneline`.
The implement skill's code-review stage ran both axes in independent fresh-context
subagents. No reviewer edited implementation files.

## Standards

Initial review of `cf308ba5bd3144d201786f7427badaef564d2bfc` found no documented
violations and one nonblocking duplicated receipt-binding heuristic. It also
identified historical-session closure as a preservation concern for Spec review.

Final review of `4956386b3bccd9d0d3f8e4123a56c57720f4b6e6`:

> No residual Standards findings. The shared `_event_receipt` validator resolves
> the earlier duplication smell. Operation-wide release and invocation-wide check
> completion preserve mutable state across retained revisions, with regression
> coverage for both interleavings.
>
> Standards: 0 documented violations, 0 reportable smells.

Sources: AGENTS.md, CONTRIBUTING.md, docs/agents/*.md, GLOSSARY.md and the toolchain
guide, plus the code-review skill's Fowler smell baseline. No docs/adr directory
exists. Tooling-enforced checks were excluded from this review axis.

## Spec

Initial review of `cf308ba` found that a check completing during plan revision
updated only its old row, leaving the current barrier stuck at `checking`.
The independently discovered historical-session abandonment concern similarly
left the current operation copy dispatchable after owner closure.

Final review of `4956386b3bccd9d0d3f8e4123a56c57720f4b6e6`:

> No residual actionable Spec findings. Stable invocation and operation updates
> address both preservation races; added regressions cover the relevant
> interleavings. Keeping unchanged rejected/unverified checks retained remains
> consistent with V5.
>
> Review was static; I did not independently rerun integration tests.

The review used ticket 22 and governing specification, state/contract, event and
structured-planning profiles. Unchanged rejection is not retried merely because
another revision unit is spent: the original failed invocation remains retained.

Final result: Standards 0 residual findings; Spec 0 residual findings.
Execution evidence is recorded separately, including the original failing
historical-session regression, rather than attributed to the static reviewers.

Both axes also inspected the test-only follow-up `d624ca0`: the unused helper goal
is cancelled through the authenticated owner boundary with its current revision,
preserving production resource limits. Standards remains 0 violations/0 smells;
Spec remains 0 actionable findings. Runtime is unchanged from `4956386`.

Both axes reviewed final test-only teardown `9117533` after the first correction
proved insufficient. The teardown uses owner listing and current-revision
cancellation after each case, preserving the eight-goal limit. Residual status
remains Standards 0 violations/0 smells and Spec 0 actionable findings.

The qualification-only `run-pytest.py`/`run-delivery-final.sh` correction was also
reviewed on both axes. The historical helper lacked a main guard and recursively
ran pytest under multiprocessing spawn. The new helper preserves exit statuses
and failure reporting while guarding pytest invocation. Reviewers found no
remaining issue and endorsed preserving the original failed XML plus reporting
latest outcomes per node explicitly. Runtime/test implementation is unchanged;
execution results remain separately recorded.
