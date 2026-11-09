# Ticket 18: admission-status uncertainty in a component fixture

The first corrected six-case matrix passed five cases, including checkpoint
continuation, restart with result-write failure, both conditional/forbidden retry
cases, and lost external-response reconciliation. The ordinary `echo` version-1
repeat-safe case observed `state=uncertain` after its 20-second status poll.
See `evidence/18/fifth-recovery-results.xml` and `fifth-recovery.log`.

The requester preserved uncertainty rather than inventing decline/non-execution
or automatically sending the same claimed action again. This observation does
not establish why the provider status was unavailable/pending. The cause remains
unconfirmed; do not describe it as a confirmed security or database defect.

Follow-up validation isolates the repeat-safe capability version as the other
retry-mode fixtures already do, and uses a bounded 45-second admission poll
within the configured 60-second acceptance window. All counter, new-request,
new-unit, approval/safety and original-completion-deadline assertions remain.
The final read checks that the original task identity/deadline remains intact;
unanswered input is allowed to reach its existing deadline while other work runs.

Do not erase allocations, reservations or dispatch claims, infer non-execution,
weaken the disk/authority guards, or broaden retry permission to make this case
pass. Full outage/availability qualification and a two-provider execution retry
remain later gates. If the uncertainty recurs, capture bounded public transport
status codes and stable request identities; never dump tokens, credentials or
unredacted container logs.

Outcome: the bounded three-mode rerun passed all three cases, and the final distinct-version repeat-safe case passed separately. The initial uncertainty did not recur in those runs; its original cause remains unconfirmed. Reports: `evidence/18/retry-results.xml` and `retry-isolated-results.xml`.
