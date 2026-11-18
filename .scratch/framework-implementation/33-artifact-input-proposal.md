# Proposal: worker artifact-input seam (ticket 33 blocker)

Status: decided by the user on 2026-11-18 (see Decisions). Tracked by [54](issues/54-received-artifact-ingress.md) and [55](issues/55-worker-artifact-input.md); nothing implemented yet.

## Problem

`profile.csv` and `checksum.bytes` take `{"artifactRef": {...}}`. A provider
handler cannot read those bytes today. There are two separate gaps.

1. **Provider ingress (prerequisite for every option).** `ArtifactStore.put`
   registers only original local uploads by the current owner. The provider
   cannot commit bytes it received from a requester's disclosure as a local
   object. `docs/toolchain/artifacts.md` lists "production artifact ingress,
   receiver input acknowledgement, provenance-aware derived-file ingestion" as
   remaining.
2. **Worker access.** Workers get bounded JSON over `JobChannel`.
   `WorkerJob.inputRefs` exists, but `_registered_inputs` accepts a reference
   only when its retained bytes equal the task's own canonical input JSON.
   That pins provenance; it does not deliver content. `OriginStore.load`
   refuses file-backed objects.

## Shared prerequisite: received-artifact ingress

The provider's receiving transport commits disclosed bytes as a **received**
object, not as an original upload. It works like this:

- **Integrity:** verify the exact length and SHA-256 named by the request's
  `artifactRef`, plus the disclosure's original-authority decision. Then fsync,
  rename, and commit the manifest with provenance
  `{originRefs, discloserAgentId, requestId/taskId, deleteBy}` from the
  original authority's terms.
- **Lifecycle:** the object is bound to that task. It is readable only by that
  task's jobs and deleted at the earlier of its retention deadline and the task
  input deadline (ticket 29 cleanup applies).
- **Receipt:** acknowledging the commit is the "durable input" receipt that
  `artifacts.md` says the target transport must produce. It is distinct from
  acceptance and from execution.

Without this, none of the options below has anything to read.

## Option A: staged read-only input file (recommended)

```text
WorkerStore.prepare(task)
  resolve task input artifactRef → local received object (ingress above)
  check: same task, digest, size ≤ contract bound, retention, live authority
  reserve disk; copy verified bytes into job staging as read-only
  job.inputRefs += exact ArtifactRef (now content-bearing)
JobChannel (SDK)
  channel.artifact(ref) → read-only binary file object (no paths exposed)
restricted profile: same file appears in the existing read-only /input mount
```

- **Fits existing boundaries.** It uses the existing read-only input mount and
  job staging, so it needs no new channel frame kinds. The restricted launcher
  changes only in what it stages, not how.
- **Authority** is checked once, at launch, inside the dispatch transaction
  that already checks identity, policy, retention and deadlines. The
  supervisor's original-deadline stop still applies. Once staged, bytes
  cannot be recalled, which matches the existing disclosure rule: "Previous
  bytes cannot be recalled."
- **Costs:**
  - It copies up to 64 MiB per job. The 16 MiB aggregate staging limit needs a
    separate artifact-input budget.
  - Disk admission must reserve it, and staging must be removed on every exit
    path.
- **Simplest handler:** `with channel.artifact(ref) as f: checksum_chunks(iter(lambda: f.read(65536), b""))`.

## Option B: streamed over the job channel

```text
worker → artifact_read {ref, offset, length≤1 MiB}
runtime → recheck guard → ArtifactReader.read → artifact_chunk {bytes}
```

- **Live revocation.** It reuses `open_disclosure`-style guarded readers. A
  known withdrawal blocks the next chunk, with no extra disk copy.
- **Costs:**
  - It adds channel protocol surface: new frame kinds, a binary or base64
    payload, sequence and replay rules, and rate limits.
  - The runtime must stay alive for the whole read.
  - Restricted workers need the launcher to relay chunks over mTLS.
  - It is slower: base64 inflates 1 MiB frames by about 33%.
- **When it pays off:** inputs far above 64 MiB, or required mid-read
  revocation. Neither is in v0.1.

## Option C: installed broker action (`artifact.read` adapter)

The worker calls `channel.action({"adapterRef": artifact-read, ...})`.

- **Advantage:** no new channel protocol.
- **Not recommended:**
  - It misuses protected-operation semantics, which assume durable intent,
    external effects and destination allowlists.
  - It is capped at 20 actions per second.
  - Byte delivery would be journalled like an external effect.

## Recommendation

1. Build **received-artifact ingress** first, as its own ticket.
2. Then build **Option A** as a second ticket. Keep Option B as a later
   extension if larger inputs or mid-read revocation become requirements.
3. Ticket 33 then resumes with installed provider handlers (criterion 1) and
   criteria 3–5.

## Decisions (user, 2026-11-18)

1. **Option A**, staged read-only input. Option B remains a possible later extension.
2. **Budgets:** a separate per-job artifact-input budget equal to the contract
   `maxInputBytes` (at most 64 MiB), and a per-agent budget of
   `concurrentTransfers × 64 MiB`, both reserved through disk admission.
3. **Lifetime:** a received object is kept until the **task deadline**
   (`completeBy`) only, never beyond the original retention. A checkpoint
   resume within the task can restage it.
4. **Ticketing:** [54](issues/54-received-artifact-ingress.md) for ingress,
   then [55](issues/55-worker-artifact-input.md) for worker input. Ticket 33 is
   blocked by both.
