# Controlled capability upgrades

Ticket: [32 — Upgrade capabilities and recover administration safely](../../.scratch/framework-implementation/issues/32-controlled-upgrades-and-admin-recovery.md).
Baseline: spec C2–C5 and the Q6 [migrations, upgrade and recovery procedures](../../.scratch/framework/implementation-and-operations.md).

A controlled upgrade replaces installed handler code, a shared library or an
image without silently switching accepted work to the new implementation. The
`mycelial upgrade` commands compute each step from the operator-owned
installation files. They never restart a service, edit an installed file in
place, publish to the network or execute handler code.

This slice covers capability draining and the dependency blast radius. The
[schema migration guide](migrations.md) covers database changes. The
[administrator recovery guide](administrator-recovery.md) covers a lost network administrator.

## Dependency manifest

Each agent keeps a dependency manifest next to its `worker_catalog`:

```json
{
  "version": 1,
  "handlers": [
    {"handlerRef": {"name": "profile", "version": "1", "sha256": "…"},
     "dependencies": ["library:pandas==2.3.3", "library:pyarrow==22.0.0"]}
  ]
}
```

- It must list **exactly** the installed catalog handlers. A missing or extra
  handler is rejected with `dependency_manifest_incomplete`, because the blast
  radius would otherwise be unknown.
- Dependencies are typed identifiers: `image:sha256:<hex>`, `library:<id>`,
  `handler:<handler sha256>` or `runtime:<id>`. Each handler implicitly also
  depends on its own `handler:` identity and its registered `image:` digest.
- At most 64 handlers and 64 dependencies per handler.

A change naming a dependency that no handler uses is rejected with
`unknown_upgrade_dependency`. If you cannot name the affected dependencies, use a
runtime-wide drain (`--runtime`), which drains the whole agent.

## Procedure

1. **Plan the drain.** This writes a new private directory (mode 0700) containing
   three files: `work-contracts.json` (the drained profile), `upgrade-plan.json`
   and `directory-capabilities.json`.

   ```sh
   mycelial upgrade plan --contracts work-contracts.json --catalog worker-catalog.json --manifest dependencies.json --change library:pandas==2.3.3 --output upgrade-1
   ```

   Every contract served by an affected capability handler moves from
   `available` to `draining`. Affected decision handlers (planner methods,
   result validators, goal/planning/policy checks) are recorded in the plan.

2. **Install the drained profile and withdraw discovery.** Install
   `upgrade-1/work-contracts.json` as the agent's `work_contract_profile` and
   restart the agent. New `work.request` messages for a drained exact contract,
   including those still waiting for an owner grant, are declined with
   `contract_unavailable`. Accepted tasks keep executing under their pinned
   exact contract. Republish the directory entry (`mycelial network publish`)
   using the `capabilityRefs` and `availability` from
   `directory-capabilities.json`. A runtime-wide drain publishes `draining`.

3. **Wait for settlement.**

   ```sh
   mycelial upgrade status --plan upgrade-1/upgrade-plan.json --database runtime-database.toml
   ```

   This takes one read-only snapshot with the runtime database reference and
   counts the remaining bindings:

   | Family | Unsettled while |
   | --- | --- |
   | `pendingRequests` | an admission decision for a drained contract is still pending |
   | `openTasks` | an accepted task for a drained contract is open |
   | `activeWorkerSessions` | a worker session for such a task is active, even after its task closed; only observed stopping settles it |
   | `unconsumedCheckpoints` | an unexpired checkpoint for such a task can still be continued |
   | `pinnedValidations` | a requester validation pins a drained validator and its authority has not ended, even between attempts |
   | `runningDecisionJobs` | a method/validator/check job for a drained handler is running |

   The command exits 0 when everything is settled and 5 otherwise. Let the work
   finish, or cancel it and wait for confirmed stopping. Never treat a missing
   or unknown observation as settled.

4. **Install the replacement and activate.** Install the new handler files,
   catalog and manifest, then run:

   ```sh
   mycelial upgrade activate --plan upgrade-1/upgrade-plan.json --contracts upgrade-1/work-contracts.json --catalog new-worker-catalog.json --manifest new-dependencies.json --database runtime-database.toml --output upgrade-1-active
   ```

   Activation rechecks settlement and refuses with `upgrade_unsettled` (exit 5)
   while anything remains. It is bound to the exact drained profile from the
   plan; an edited profile is refused with `upgrade_plan_mismatch` before any
   database read. Without `--replacement`, the drained contracts return to
   `available` unchanged on the new implementation. A `--replacement
   publication.json` installs a new exact contract for a drained name. It must
   use a new version: a name/version this agent has ever accepted keeps its
   first digest, and reusing it is refused with `contract_version_reused`. Every
   available contract needs an installed capability handler
   (`replacement_handler_missing`). Install the resulting `work-contracts.json`,
   restart the agent and republish the directory entry from
   `directory-capabilities.json`.

## Roll back an image

`mycelial database plan` shows the phase of each step. The phase decides what is possible:

| Steps since the old image | Way back |
| --- | --- |
| None, or only `expand` | Stop the new container and start the old one. Do not change the database |
| Any `backfill` or `contract` | None. The old image refuses to start. Install a repaired build and run `database migrate` again |

- Keep the drained profile installed in both directions. A rollback does not settle work:
  run `upgrade status` again before you activate.
- A task with an unknown result stays unknown. No image runs it again.
- Usage continues from its last value.
- Before the next migration, make a new backup with the build that last changed the schema.
- Never edit `control.alembic_version` to make an old image start.

Evidence: [52-validation.md](../../.scratch/framework-implementation/52-validation.md).

## Security precedence

Planning and activation only ever restrict availability. A suspended contract
keeps `suspended: true` through both steps and is never advertised. Suspension
applies to accepted work immediately (`security_suspension`), without waiting
for the drain to finish. Membership suspension and revocation stay independent
and continue to apply during an upgrade. Other agents offering the same
capability are unaffected.

## Boundaries

- Decision handlers are drained by the settlement gate, not by refusing fresh
  invocations. `pinnedValidations` may over-count a finished validation until its
  authority ends; this delays activation and never settles a usable pin.
  Planning methods are owner policy definitions, not installed handlers; their
  condition and goal checks are covered while they run as decision jobs. A validator, method or check pinned by accepted work keeps
  running until that work settles. A pinned invocation of a handler that has
  been removed fails closed with `installed_handler_unavailable`; it is never
  redirected to another handler.
- The commands read and write local files and one read-only database snapshot.
  Restarting services and publishing the directory entry remain explicit
  operator steps. `status` does not verify that the drained profile is the one
  the running agent loaded; install it and restart before waiting for
  settlement. Even if the directory is stale, admission still declines drained
  contracts once the drained profile is live.
- Output files are written once into a new 0700 directory through its
  descriptor and fsynced. A failed write leaves the partial directory in place
  for inspection; choose a new `--output` path to retry.
- Evidence: `tests/test_upgrades.py` (planner, admission and CLI seams) and the
  opt-in `tests/integration/test_upgrade_settlement_postgres.py`
  (`MYCELIAL_UPGRADE_INTEGRATION=1`, real TLS PostgreSQL). These contribute
  slices of A05, A39, A40 and A82. They do not pass those whole acceptance IDs
  or any later release gate.
