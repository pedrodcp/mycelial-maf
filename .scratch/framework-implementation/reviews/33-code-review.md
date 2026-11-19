# Ticket 33 two-axis review

Initial fixed point: `484cd4edb84a69e950ad87adff4d83772cd19085` (PR #42 base).
Reviewed head: `2bd152f`; command `git diff 484cd4e...2bd152f`.
Standards and Spec ran as separate agents with fresh contexts, read-only.
The reports below retain their independent findings and priorities.

## Standards

Three documented-standard breaches; no additional baseline smells warranted reporting.

1. **[P1] Stalled upload holds public ingress indefinitely** —
   `src/mycelial/services/http.py:993–997`, `async for chunk in request.stream()`.
   The streaming branch bypasses the middleware timeout. A silent sender makes
   the receiver time out, but leaves the handler waiting and retaining ingress.
   Repetition exhausts public ingress. Violates AGENTS.md resource limits,
   spec H2 and the artifacts guide's 30/120-second bounds.
2. **[P1] Rejected worker dispatch permanently leaks transfer capacity** —
   `http.py:982–991`, `ensure_future(shared.run(upload.run, control=False))`.
   `begin` reserves admission before the executor call. Intervening ordinary
   requests can exhaust executor permits, so `run` never performs its cleanup.
   Two races disable the default pool until restart. The read-only ASGI
   reproduction returned HTTP 429 with an active transfer and no free permit.
   Violates AGENTS.md resource limits and spec H2.
3. **[P2] Upload deadline cannot bound a blocking source callback** —
   `identity/_http.py:142,163–174`, `await asyncio.to_thread(next_chunk)`.
   Timeout cancels the await, but `asyncio.run` waits for its default executor
   during shutdown. A 50 ms deadline with a 300 ms read returned after 307 ms.
   Violates the artifacts guide's requirement to bound blocking source reads
   and AGENTS.md resource limits.

Initial total: **3**; worst within Standards: **P1**.

## Spec

Two correctness/security findings; zero unrequested scope additions.

1. **[P1] Silent uploads escape HTTP idle/total deadlines** — `http.py:993`
   awaits another body chunk before seeing receiver completion. Receiver timeout
   does not release the HTTP coroutine's ingress/socket capacity. Proposal 58
   requires “the 120 s total deadline” and “a 30 s idle deadline.” Race reception
   against completion and enforce an independent HTTP deadline. The old stalled
   test resumes after 35 s and does not cover a never-resuming peer.
2. **[P1] Peer timestamps extend local result retention** —
   `received_results.py:204` uses untrusted `retention.collectedAt` as the local
   policy clock. With a 60 s local limit, claims ending in 300 s and a peer clock
   120 s in the future, receipt can last 180 s. Spec D2 says “their local policy
   may require earlier deletion”; Q5 requires “earliest relevant source expiry
   plus any tighter recipient rule.” Clamp to first server receipt, retaining
   earlier sender time and immutable retry lifetime.

Final Linux cross-service/fault evidence was still incomplete at this head.
Ticket 33 requires “meaningful denial, race/fault and restart cases.” This does
not move the separately scoped deployment, restricted, recovery or release gates
into this PR.

Initial correctness total: **2**; worst within Spec: **P1**.

## Corrections under re-review

- HTTP reads race receiver completion under an independent 120 s deadline.
  Receiver idle failure cancels a never-ending body read. Rejected dispatch
  releases only an unstarted reservation; running workers retain actual capacity.
- Source callbacks use at most four daemon guards, following `BrokerHttp`'s
  existing boundary. A timeout closes the send; busy callbacks keep their permits
  until returning and cannot send a late chunk or block transport/process close.
- Result collection time uses the first matching authenticated inbox timestamp
  (or an earlier sender timestamp), across actions for the same task/source.
  Requester policy therefore remains an independent earlier bound.
- The installed reference harness starts result consumption after both independent
  tasks return, schedules online refresh from observation start, and waits for
  fresh snapshots outside SQL before spending each validation/check attempt.
  The five-second in-transaction guard remains enforced.

Regression evidence: `upload-bounds-red.log` records three genuine failures;
the final 23-case focused upload/SDK cohort passes. The corrected result-clock
red fails on the future timestamp, and the final real PostgreSQL custody cohort
passes 39 cases. Original fixture-size mistakes and all prior workflow failures
remain in the evidence index. Final review/flow results follow after completion.

## Final Standards re-review

Reviewed `2bd152f..74dedb5`, read-only. All three earlier findings are resolved.
HTTP reception races receiver completion under a total deadline; rejected
admission frees only unstarted reservations; bounded daemon source callbacks keep
their permits until completion and cannot send late or hold shutdown. This follows
the existing `BrokerHttp` mechanism. The regression cases cover the failure modes.
**Zero remaining documented-standard breaches or actionable baseline smells.**

## Final Spec re-review

Reviewed `74dedb5`, read-only. Both earlier findings are resolved. HTTP enforces
idle/total completion; result collection uses the first retained authenticated
receipt for the same sender/task/source across actions, or an earlier sender
clock. Missing anchors deny receipt and custody retries preserve their receipt.
Readiness runs outside SQL using observations younger than three seconds; its
five-second transaction guard still denies a race that outlasts freshness.
**Zero remaining correctness/security findings or unrequested scope additions.**
The complete Linux workflow subsequently passes in `reference-matrix-7.xml`.
These reviews alone do not qualify any later deployment or release gate.

Final review totals: **Standards 0; Spec 0**. Original findings remain above.

The final incremental review also confirms that `permission()` appropriately
uses the existing online `DisclosureRecipient.verify` path for already claimed
originals, retaining the timestamp before verification. Custody still claims
before bytes and before commit; the five-second guard is unchanged. Both axes
reported zero new findings. The three-second harness readiness margin is a
functional allowance, not a grant that outlasts that guard.
