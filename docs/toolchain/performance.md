# Local performance and collaborator selection

Ticket 28 implements observer-private performance evidence and durable default
selection. Neither successful history nor a ranker grants work or data authority.

`WorkRequester` orders configured candidates by stable agent ID, starting after
the last used ID for that capability name. Its normal directory, exact contract,
policy, membership, disclosure, retry and budget checks still apply. The cursor
advances in the same transaction as the immutable attempt; failed transactions
leave it unchanged. A stale concurrent proposal receives `selection_changed`
before creating an attempt. Restart and membership changes preserve comparison
with the last ID, even when that participant is no longer eligible.

`PerformanceStore.observe` is an installed compatibility boundary, without HTTP
write access. The installed application must authenticate its provider observations
and establish current context authority in the supplied transaction. The requester
records authenticated declines automatically, with unknown attribution. Installed
result adapters record terminal/uncertain execution and exact task/contract lineage.
Only the requester's actual pinned validation journal supplies validation status;
provider completion and schema/application checks remain separate. Unverified
completion and network uncertainty cannot become validated success or proven
provider failure. The observer supplies attributed failures only from trusted
causal evidence; peer reason strings never become attribution.

Samples are immutable, scoped to exact provider/capability/contract and deduplicated
by request/task/validation lineage, including the actual validator invocation. Record settled observations once; transport
retries return the same sample. Different requests remain distinct attempts. A
changed observation with the same lineage is a conflict. The first receipt clamps
history to 30 days or the caller's earlier permitted bound; retries cannot refresh
it. Expired samples are excluded from reads and ranking. Physical cleanup belongs
to ticket 29. Safe metadata contains no raw results, private criteria or errors. Structured safe reasons remain distinct from causal
attribution; free-form peer messages and private check details are excluded.

`PerformanceStore.rank` is an optional installed proposal boundary. The caller
supplies at most three already eligible exact contracts and a live authority guard.
Only an owner-activated installed handler with role `ranker` can run. The existing
bounded decision pool spends a stable invocation before execution. Its input
contains local sample counts, censoring and up to 16 outcome/attribution records
per exact contract. Missing history is represented by zero samples, never exclusion.
Output must be an exact permutation of the supplied candidates. Errors cannot
create a dispatch permit or mutate evidence. Consumers must recheck eligibility,
policy, disclosure, retry safety and limits at dispatch; the default requester
uses rotation and does not automatically enable an optional ranker.

Owners inspect bounded pages through `GET /v1/owner/agents/{agentId}/performance`,
`PerformanceClient.samples` and:

```sh
mycelial performance list --profile owner.toml --url https://agent.example/ \
  --agent-id UUID --limit 25 --json
```

Pages expose the retained sample count and whether the returned subset is censored.
Each page rechecks owner authority; cursors are bound to observer, principal and
query. No shared reputation service or scalar trust score is introduced. Migration
`0023_performance` requires explicit operator migration and reprovisioning of the
runtime's least-privilege grants before startup. This component does not qualify
the full reference applications, deployment topologies or release workloads.
