# Ticket 21 review

Base: `cefbad9a92341ce948684837ccab641c0c5f1b02` (integrated ticket 20).
Implementation: `7a3f53c`; fixes: `e859556`.
Command: `git diff cefbad9a92341ce948684837ccab641c0c5f1b02...HEAD`.
Two independent fresh-context agents reviewed Standards and Spec. Both also
reviewed the fixes in the working tree before the fix commit. Standards performed
a final committed-source pass at `28504ff`, including root-type binding and
history-aware reservation protection.

## Standards

Zero findings after re-reviewing the full feature and fixes against `cefbad9`.
The fixes preserve existing authorization, bounded worker execution, durable
identities, and dispatch fencing. No actionable documented-standard breach or
baseline smell found.

## Spec

Zero remaining actionable Spec findings. The root goal-type check and
history-aware reservation checks resolve the final two issues. The added denial
and retry-history tests cover the reported scenarios. This source review does
not establish Linux test results or later qualification gates.

## Resolved functional findings

- Persist condition-input digests when activating; consume the fixed decision
  output's `outcome` field and retain UUIDv4 subgoal invocation identities.
- Preserve observation-only reconciliation after pursuit/activation stops while
  current authority continues to fence every fresh dispatch.
- Release confirmed never-sent/nonaccepted work without releasing uncertain
  earlier attempts, including when a replacement becomes unfulfilled.
- Recheck the planning deadline at the activation linearisation point.
- Reject a root method that belongs to another goal type at the installed
  activation seam; reconstruct the graph from the approved templates.

Final counts: Standards **0**, Spec **0**. Qualification results and original
failed attempts are recorded separately in the ticket evidence.
