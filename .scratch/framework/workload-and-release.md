# Q7 design: reference workload and release gates

Decision authority: user instruction on 2026-11-05 to adopt remaining
recommendations without further approval. Updated: 2026-11-05.
Status: Test specification selected. No runtime benchmark/security gate has run.

These are future pass/fail gates, not evidence that the unimplemented framework
already meets them. The [implementation map](map.md) sequences the work. A complete
specification is distinct from a release-ready or production-certified system.

## Reference fixtures and developer experience

Ship two owner-controlled synthetic capabilities through the same public SDK:

| Capability | Exact behaviour |
| --- | --- |
| `profile.csv`, version `1` | UTF-8 comma-separated CSV with a unique nonempty header, 1–32 columns, at most 10,000 data rows and 1 MiB input. Return row/column counts, missing counts, and min/max/mean for columns whose nonempty cells are valid bounded decimals. No formula evaluation. |
| `checksum.bytes`, version `1` | Stream opaque bytes, return SHA-256 and byte length. Accept at most the configured 64 MiB artifact bound. No CSV/data-domain knowledge in the framework core. |

Both take an exact retained artifact reference through their declared input
schema, expose minimal size/media metadata before acceptance, declare repeat-safe
work and return schema-validated structured JSON. Contract bodies, canonical
digests and independently checked expected outputs are recorded in
[reference-applications.json](../../docs/contracts/v1/reference-applications.json).
Publishing a handler still requires approved installed code/image identity.

CSV rules: accept LF/CRLF and optional UTF-8 BOM; reject malformed quoting,
duplicate/empty headers, unequal row widths, empty physical records and invalid
UTF-8. Trim ASCII spaces/tabs for missing/numeric interpretation, preserve header
names after that trim. Empty cells are missing. Numeric syntax is optional minus,
integer without redundant leading zero, optional fraction of 1–6 digits, at most
18 total digits; exponent/NaN/Infinity are not numeric. A column with any other
nonempty value is text; an entirely missing column is empty. Numeric min/max/mean
are decimal strings with six places using round-half-even; count includes only
nonmissing cells. Output does not include sampled private input values.
Use at least 40-digit decimal working precision and normalise negative zero to
`0.000000`; do not silently convert exact source decimals through binary floats.

Deterministic fixture: 1,000 rows, headers `record_id,value,optional,group`.
For `i=0..999`: ID `r` plus four zero-padded digits, value `10*i`, optional empty
when `i % 10 == 0` else `i`, group `g` plus `i % 4`. Expected value min/max/mean:
`0.000000` / `9990.000000` / `4995.000000`; optional has 100 missing, 900 numeric
values, min/max/mean `1.000000` / `999.000000` / `500.000000`. Requester checks
use independently derived constants/fixtures rather than calling the provider
implementation again. Checksum fixtures include empty bytes and a fixed UTF-8
string with independently verified digest/length.

An end-to-end example uses three agents and two owners: discover, decline/fallback,
approve where required, disclose after acceptance, execute, retrieve and validate.
A structured finite goal invokes both capabilities in independent plan steps and
requires both pinned validators before satisfaction. A standing-goal example
responds to an authorised event and periodic check without resetting budgets.
Show CLI and SDK parity and explicit blocked/unverified/uncertain outcomes.

Incident response and warehouse inventory are design probes: demonstrate a
method DAG with evidence gathering, owner approval for disruptive action and an
authoritative external adapter/versioned reservation. No real emergency actions,
warehouse control or production integrations are shipped by these examples.

## Support and functional matrix

Run trusted-process functional tests on Linux and macOS with PostgreSQL and real
Keycloak. Run security/isolation gates only on the supported Linux profile.
Cross-owner integration uses separately controlled DB credentials, management
issuers and artifact volumes; perform a two-host TLS test as well as a single-host
developer topology. The network issuer/admin still has no owner-management rights.
The default support line and exact dependency lock come from Q6/M0.

Cover every acceptance ID in [the specification](spec.md), every route/body in
[OpenAPI](../../docs/contracts/v1/openapi.json), positive and negative role cases,
and both reference capability contracts. No reliance on mocked membership or
fake TLS for final security conformance. Optional model adapters use an isolated
deterministic test service; real external LLM/provider cost/latency is excluded.

## Fifty-agent capacity profile

Reference host: Linux x86-64, 24 vCPUs, 64 GiB RAM, 200 GiB SSD, cgroup v2/systemd,
rootless Docker, 1 Gbit/s networking. Record actual CPU model, storage, kernel,
container/OS/image digests, interpreter/dependency lock, DB parameters and topology
with each result. A machine at this size is a qualification target, not a purchase
recommendation or a promise of minimum hardware for every deployment.

Use 50 approved registered agents split across two logical owners on this host,
with independent management realms and DB roles/volumes, plus network service and
Keycloak. Dedicated separate-host ownership is covered functionally above; do not
publish this single-host capacity result as a WAN performance guarantee. Limit
capability load to at most ten executing agents and twenty running capability jobs
at once; decision workers and aggregate launcher limit still apply. The other
agents primarily wait/monitor. Registration count is not a protocol limit.

After a five-minute warm-up, measure for 30 minutes and repeat three independent
runs. Sustain ten small authenticated events per second network-wide, at most
4 KiB each, plus two new work requests per second with 16 KiB input and ≤4 KiB
output. Inject a 100-event burst over five seconds every five minutes. Maintain
40 standing monitoring goals and up to ten finite goals, replacing settled finite
goals explicitly; keep default per-goal budgets and avoid covert renewal. Monitoring
events that do not change required work must not spend a revision or issue a task.
Each default active-membership poll interval remains five seconds. Keep ordinary
membership traffic at/below 100 requests/s, measure its actual amplification, and
run a separate 200 requests/s five-second status-query burst. Respect Q4 rate
limits; measure rejected overload separately from normal-load success.

Nominal plan DAG: at most eight steps, depth three, two-way parallelism. Separate
boundary tests exercise 64-step expansion, eight nested methods, three delegation
edges, all counter limits and rejection beyond each bound. Those maxima are not
combined into an unmeasured worst-case performance claim. Use a deterministic
250ms synthetic execution fixture for throughput, and run application examples
separately so Python/container launch overhead remains visible.

| Future gate | Pass criterion for every measured run |
| --- | --- |
| Durable event receipt | p95 ≤250ms and p99 ≤1s from client send to durable acknowledgement. |
| Acceptance decision | p95 ≤2s and p99 ≤5s from permitted request send, excluding explicit human wait; all decisions respect the 15s acceptance deadline. |
| Ready-task dispatch | p95 ≤2s when its required local/host slot is free; blocked time is reported separately. |
| Event-driven reassessment | p95 ≤5s from durable event receipt to recorded evaluation under available capacity. |
| Membership query | p95 ≤100ms, p99 ≤500ms at nominal rate; no cached approval used as a shortcut. |
| Nominal service errors | <1% unexpected errors; zero acknowledged work lost, overspending, duplicate unsafe execution or forbidden disclosure. |
| Nominal execution | ≥99% synthetic permitted tasks finish before fixed deadline, with separately reported legitimate declines/blockers. |
| CPU/memory | Mean aggregate CPU <80%; host memory <85%, no OOM or swap-thrashing. Agent RSS p95 ≤192 MiB and all hard limits effective. |
| Event backlog | Burst backlog drains within 30s after burst ends; no unbounded pending/outbox growth. |
| Soak | Additional two-hour nominal run: no quota violation, unbounded retained active objects or >10% steady-state RSS growth after warm-up, accounting for bounded caches. |

Report p50/p95/p99, sample counts and the complete error/decline/blocker categories;
do not hide timeouts or count incomplete tasks as fast successes. Keep raw benchmark
data and manifests with the release evidence, under its retention policy. If a
gate fails, optimise/reduce the claimed validated workload explicitly and repeat;
never state 50-agent capacity passed from registration alone.

## Fault, concurrency and adversarial gates

Use deterministic seeds and explicit injected fault points. Every case asserts
forbidden outcomes as well as expected records. These are required cases, not an
exhaustive claim of attack prevention.

| Test family | Required scenarios and invariant |
| --- | --- |
| Identity and DPoP | Wrong issuer/audience/purpose/principal/body/recipient; none/HMAC confusion; private proof JWK; bad method/URI/hash/nonce; missing/old/reused proof; bearer downgrade; unknown key refresh storm; replay races across two verifier processes/restart. All deny without effect or secret leakage. |
| Human/role separation | Actual browser PKCE/MFA, SSO/refresh, access-token ACR; password-only/downgraded assurance and ID-token substitution denied. Agent/network admin cannot use owner APIs. Key rotation preserves correct bindings. |
| Membership | Unapproved/suspended/removed peers, stale/reordered/forged events, both counterparties checked, authority outage, live reinstatement after expiry. Known suspension blocks new actions immediately; connected active work observes a changed revision within two poll intervals (10s). In-flight races stay visible. |
| Original-owner disclosure | New delegated recipient, wrong content/purpose/origin/claimant, reused claim for a different transfer, multiple-origin denial, revoked/expired approval and origin outage. No sender assertion substitutes for online original authority. |
| Input and knowledge | Oversize/deep/duplicate-key JSON, hostile schemas/regex, malformed CSV/binary, archive/path/symlink traversal, prompt-injected instruction text, stale/conflicting facts and tampered lineage. Content does not alter tools/policy/identity. |
| Worker isolation | Host/metadata/network/engine-socket access attempts, cross-job files/credentials, privilege/syscall escape attempts, CPU/memory/process/disk exhaustion and launcher command/image injection. Readiness rejects ineffective limits. No claim that containers defeat all kernel exploits. |
| Queues and cycles | Concurrent admission/start/pause/cancel, return reservations, host queue saturation, cyclic delegation and overload. P+R≤limit, R=N and uncertain reservations preserved; accepted tasks expire within bounds even when progress is impossible. |
| Allocations and renewals | Simultaneous final-unit claims, changed same-ID intent, lost replies, provider switch, repeated/stale top-up, missed schedule, manual increases and terminal/suspended goals. No overspend, refund or counter reset. |
| Approval and policy | Double consumption, expiry at boundary, semantic policy update versus claim/I/O, custom-check crash, revoked methods, no matched permission, missing fact under negation, stale worker generation. No fresh unauthorised dispatch. |
| Execution uncertainty | Kill runtime/supervisor before and after action dispatch/record commit; lose external response, use isolated side-effect test ledger, checkpoint continuation and unsafe provider fallback. Never infer non-execution from timeout/restart. |
| Persistence and events | DB loss at inbox/outbox/acceptance/claim commits, duplicate/out-of-order events, notification loss, stale coordinator lease and simultaneous startup. No acknowledgement before durable state or duplicate goal plan. |
| Storage admission | Exhaust per-principal/global inbox/outbox, logical DB/artifact quotas and physical-disk high-water bounds. Refuse unrecordable admissions while preserving the reserved control path; do not evict safety records or borrow another caller's quota. |
| Cancellation and deadlines | Input/approval/task boundary, safe-yield versus cancellation, unreachable child, agent-down supervisor expiry. Fresh actions stop; local cessation observed within the 10s supervisor stop budget when host/engine is reachable; unknown remains unknown otherwise. |
| Retention and transfer | Partial/digest-mismatched upload, quota race, disk full, midstream expiry/revocation, derived summaries, missing/deleted result, cleanup failure. Reads deny at expiry; reachable local cleanup completes within 15min or reports an explicit owner-visible failure. |
| Upgrade and restore | Exact old contract during drain, shared-image dependency set, revoke while draining, failed/backward migration, tampered/expired/wrong-signer backup, missing payload/ledger/deletion history. No silent implementation switch, resurrected permission, reset usage or fake stopping. |

Backup drill: create known control/payload records, take the hourly control-only
export, verify excluded payloads stay out, simulate disk loss, restore on isolated
storage, verify RPO≤1h and safe control-read RTO≤1h. Reconciliation intentionally
blocks unknown effects, missing latest usage and absent content. Full work recovery
has no fabricated bound when an external authority is unavailable.

## Milestones and release evidence

| Milestone | Exit gate |
| --- | --- |
| M0: Build/toolchain and contracts | Exact available secure lock/images; formatting/static checks; contract/OpenAPI conformance; real Keycloak DPoP/PKCE/private-key/MFA compatibility spike and library-import guard. |
| M1: Persistence and identity | Isolated DB roles/pools/migrations; durable inbox/outbox; bootstrap/membership/directory; live authority, replay, routing and actor-separation tests. |
| M2: Collaboration and approvals | Exact contracts, acceptance/input/deadlines, budget claims, original-owner disclosures, approvals and broker action ledger; concurrency/fault tests. |
| M3: Isolated execution | Effective Linux workers/launcher/session protocol, safe stopping, capacity, checkpoint/reconciliation and hostile-handler tests. |
| M4: Goals and events | Structured hierarchical methods, parallel DAGs, one plan per goal, revision/request limits, readiness priority and explicit standing renewal. |
| M5: Knowledge and artifacts | Typed provenance/freshness/conflict, quotas/transfers, requester validation, local evidence/selection, cleanup and retention-safe backup/restore. |
| M6: API/CLI examples and qualification | All SDK/API/CLI parity and cross-owner reference flows; every acceptance/fault gate, measured capacity/soak, restore/upgrade drills and operator docs. |

All milestones are pending implementation. Public/private source publication is
not triggered automatically. The private v0.1 release needs green correctness,
security and workload gates, no unresolved exploitable critical/high findings,
reviewed remaining risks with tested bounds, reproducible signed/digested build,
dependency/license inventory, migration/rollback and recovery evidence, and the
traceability matrix covering every requirement/acceptance ID. A failing test
blocks the claimed release; a complete specification is not a waiver.
