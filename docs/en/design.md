# lamvmgr Design Document

lamvmgr is a reverse proxy and lifecycle manager for [AWS Lambda MicroVMs](https://docs.aws.amazon.com/lambda/latest/dg/lambda-microvms-guide.html). A single binary receives HTTP requests, proxies each one to a MicroVM running the target image, and manages that MicroVM's full lifecycle — launch, reuse, idle standby, and teardown. See `CLAUDE.md` for the motivation and design philosophy; the data plane (routing, the domain-suffix convention) follows [`fujiwara/lamux`](https://github.com/fujiwara/lamux), and the lifecycle management is lamvmgr's own concern.

The same binary runs on both Lambda and non-Lambda environments via [`fujiwara/ridge`](https://github.com/fujiwara/ridge).

## The core idea

A Lambda MicroVM can be **suspended** (its memory and disk snapshotted, compute charges paused for up to 8 hours) and later **resumed**. It is tempting to treat suspend as the default idle behavior, but measurement says otherwise: on this platform suspend/resume is neither free nor instant, and a suspended MicroVM keeps consuming its 8-hour lifetime while it waits. So lamvmgr's default is **not** to suspend. A MicroVM that finishes a request stays *running but idle* for a while — cheap to reuse, instantly warm — and is simply terminated once its idle streak expires. Suspend becomes an opt-in stage for images that explicitly want it.

The observable contract lamvmgr preserves is "a warm MicroVM answers fast," and it delivers that with a running-idle standby, not with a suspend/resume cycle.

## Lifecycle model

Every MicroVM moves through a small state machine, recorded in a DynamoDB ledger (see [The ledger](#the-ledger)):

| State | AWS state | Routable? | Meaning |
|---|---|---|---|
| Provisioning | PENDING | no | Just launched (`RunMicrovm`), not yet RUNNING |
| Active | RUNNING | no (1 request = 1 MicroVM) | Serving a request, or a probe reports it busy |
| Idle | RUNNING | **yes (Tier 1)** | Warm standby; reusable at zero start cost |
| Suspended | SUSPENDED | **yes (Tier 2)** | Snapshotted; only exists for images with `suspend-max > 0` |
| Terminated | TERMINATED | no | Gone; the ledger record is deleted |

lamvmgr keeps the Lambda execution-environment analogy: **one MicroVM serves one in-flight request at a time.** When the only MicroVM for an image is busy and another request arrives, a new MicroVM is launched, exactly as Lambda adds a sandbox — there is no co-tenancy on a busy MicroVM. Reusing an *idle* MicroVM for the next request is the warm-start equivalent and is encouraged; reusing a *busy* one is not.

### The exit pipeline and its three knobs

Once a MicroVM goes Idle, it travels an exit pipeline toward Terminated. How far it travels is declared not by a strategy enum but by how long it is allowed to dwell in each stage — `0` skips a stage:

```
Active ──(idle-timeout)──▶ Idle ──(idle-timeout elapsed)──▶ [Suspended ──(suspend-max)──▶] Terminated
```

- **`idle-timeout`** (default `2m`): how long a MicroVM stays in Idle standby before leaving it. `0` means it never enters standby — it is terminated the moment it would go idle (a one-shot MicroVM).
- **`suspend-max`** (default `0`): how long a MicroVM may stay Suspended. `0` means the Suspended stage does not exist for this image, so leaving Idle goes straight to Terminated. A positive value inserts the Suspended stage, and reclamation after `suspend-max` is delegated to AWS's native idle policy (see [The tick](#the-tick)).
- **`drain-headroom`** (default `10m`): a remaining-lifetime guard. A MicroVM whose remaining lifetime (8h − age) has dropped below this is never handed a new request and is retired early, so a reused MicroVM can always finish its request before the platform's 8-hour cap reclaims it.

These three combine into recognizable operating recipes — the names live in this document and the README, not in a config enum:

| Recipe | Setting | Behavior |
|---|---|---|
| One-shot | `idle-timeout: 0` | Never reused; a fresh MicroVM per request |
| Warm standby (default) | `idle-timeout: 2m` | Stay running-idle, reuse, then terminate |
| Full | `idle-timeout: 2m, suspend-max: 30m` | Also snapshot idle MicroVMs and resume them on demand |

## Placement

On each request, after resolving the target image's `LifecycleConfig` and confirming its `Trigger` is `http` (see [Configuration](#configuration)), `acquireMicrovm` obtains a running MicroVM in this order:

1. **Concurrency gate (before any tier).** Count the image's in-flight MicroVMs (records in Provisioning or Active, derived from one ledger `List`). If already at `MaxConcurrency`, return a 429 sentinel with no queueing. The gate precedes every tier because a Tier 1 idle→active claim also adds to in-flight.
2. **Tier 1 — reuse an idle MicroVM (~0s).** List Idle records, drop those failing the `drain-headroom` guard, and try the one with the *least* remaining lifetime first (old MicroVMs are used up before new ones). Winning is a conditional idle→active update; a lost race falls through to the next candidate. Skipped entirely when `idle-timeout: 0`.
3. **Tier 2 — resume a suspended MicroVM (~1s).** Only for images with `suspend-max > 0`. Same candidate selection and guard as Tier 1; the exclusive suspended→active claim must win before `ResumeMicrovm` is issued. A candidate that fails to resume (native already reclaimed it, or it never reaches RUNNING) drops its now-stale record and falls through.
4. **Tier 3 — fresh launch (~2s).** `RunMicrovm`, register the ledger record, wait for RUNNING, mark it Active, and start its tick.

Tiers 1 and 2 both hinge on a single rule: **claim before you act.** The right to reuse (or, on the tick side, to terminate or suspend) a MicroVM is won by a conditional write against its ledger record; only the winner then touches the MicroVM itself. This makes concurrent claimants resolve to a single winner in DynamoDB, and it is why a request can never start proxying to a MicroVM that a tick is simultaneously tearing down.

## The ledger

lamvmgr requires **one** DynamoDB table (default name `lamvmgr`) as a hard dependency. At startup, `--auto-ensure` (default `true`) creates the table and enables TTL on the `ExpiresAt` attribute; `--no-auto-ensure` only verifies it exists. Either way, Run fails immediately if the table is absent (fail-hard). On Lambda runtime, `--auto-ensure` likewise ensures the EventBridge Scheduler schedule group; off Lambda the group is never touched. For local development, `docker compose up -d` starts dynamodb-local (point lamvmgr at it with `AWS_ENDPOINT_URL_DYNAMODB`) and dynamodb-admin at `http://localhost:8001`.

The ledger holds **one item per MicroVM** (`vmRecord`), keyed so every MicroVM of an image shares a partition:

| Attribute | Purpose |
|---|---|
| `PK = IMAGE#<imageArn>` / `SK = VM#<microvmID>` | Per-image partition, one item per MicroVM |
| `State` | provisioning / active / idle / suspended (terminated = item deleted) |
| `Endpoint` | The MicroVM's proxy target |
| `CreatedAt` | Basis for remaining-lifetime (8h − age) |
| `LastActivity` | Time of the last state transition: the idle-streak start for an Idle record, the stale-reclaim clock for an Active record |
| `Version` | Optimistic-concurrency token — a fresh ULID on every write (see [Concurrency](#concurrency-claim-before-act-and-the-version-token)) |
| `ExpiresAt` | DynamoDB TTL: `CreatedAt` + 8h for most records, shortened to the suspend window for a Suspended one (restored to `CreatedAt` + 8h on a Tier 2 resume); a self-healing backstop against a leaked record |

The logical state is reconstructed as *AWS state × ledger record*: the ledger holds only what AWS doesn't (the logical `State`, timestamps), while the AWS state is read from the control plane on each tick. The `vmLedger` interface exposes exactly the operations the placement and tick paths need, and the write discipline is matched to each operation's contract rather than uniform:

- **`Register`** — create a Provisioning record, guarded by `attribute_not_exists` (nothing to compare a version against on creation).
- **`SetState`** — transition a record the caller already owns (just registered or just claimed), guarded by an optimistic version check and retried on conflict. A no-op if the record no longer exists — it never recreates a vanished record.
- **`TransitionState`** — the tick's observation-conditioned transition (active↔idle): a conditional move that *gives up* on a version mismatch rather than retrying, so a tick never overwrites a state a concurrent claim just moved on from.
- **`AcquireIdle` / `AcquireSuspended`** — the Tier 1 / Tier 2 claims: conditional idle→active / suspended→active updates. `AcquireSuspended` also restores the suspend-shortened `ExpiresAt` to `CreatedAt` + 8h.
- **`ClaimForTermination` / `ClaimIdleForSuspend`** — the tick's retirement claims: a conditional delete (of a still-idle *or* stale-active record) / a conditional suspend (of a still-idle record).
- **`Restore`** — the compensation for a `TerminateMicrovm` that fails after its claim: recreate the deleted record, guarded by `attribute_not_exists`, so the next tick can retry the retirement.
- **`List`** — return every record for an image in one strongly consistent query; the caller derives the concurrency gate's in-flight count (Provisioning + Active) and each placement tier's candidates (Idle / Suspended) from that single snapshot.

The in-flight count folds in what used to be a separate concurrency-lease item: because one MicroVM serves one request, "in-flight count" is simply the number of records in Provisioning or Active, so no distinct lease is needed. Idle and Suspended records are warm/parked and are not counted — the same semantics as Lambda not counting a warm sandbox.

### Concurrency: claim-before-act and the version token

The ledger is the single source of truth for a MicroVM's logical state, and every mutation goes through it before any AWS resource is touched. Correctness under concurrent Lambda invocations rests on three rules:

1. **Claim before you act.** A request (placement) or a tick (retirement) first wins a conditional write against the record — its `State` *and* `Version` must still match what was read — and only the winner then calls `RunMicrovm` / `ResumeMicrovm` / `SuspendMicrovm` / `TerminateMicrovm`. DynamoDB serializes the conditional writes, so concurrent claimants resolve to a single winner, and a request can never start proxying to a MicroVM a tick is simultaneously tearing down.
2. **The version is a ULID, not a counter.** Every write stamps a fresh `Version` (a ULID). A monotonic counter could recur after a delete-and-recreate (the ABA problem) and let a stale expected-version match a reincarnated record; a ULID is globally unique and time-ordered, so a version check can never accidentally succeed across the boundary of a record's life.
3. **Push through where you own the record; back off where you race for it.** `SetState` — used only on a record the caller just registered or claimed, with no competing writer — retries a few times through version conflicts to make its transition stick. The claims and `TransitionState` do the opposite: a version mismatch means another caller already won, so they give up immediately (the next tick re-observes afresh) rather than clobbering the winner.

**Auto-release.** A claim can be won and then lost to a crash — the process dies after marking a record Active but before finishing the request. An Active record that has gone `autoReleaseTimeout` (20m, comfortably past Lambda's 15m execution cap) without a state transition is therefore treated as stale: a tick claims it (same claim-before-act) and terminates it, so a leaked lock is always eventually reclaimed. This is the concrete reason the ledger — not AWS state alone — must be the source of truth: only a ledger the manager fully controls can express its own locks and reclaim the ones it drops.

## The tick

For a MicroVM that can go idle (`idle-timeout > 0`), lamvmgr drives a periodic tick, split Producer/Consumer:

- **Producer — `probeScheduler`.** On Lambda, `eventBridgeProbeScheduler` creates one EventBridge Schedule per MicroVM, which invokes the running Lambda; the invocation is interpreted as a request to lamvmgr's own internal API (`/internal/probe`), authenticated by a per-process token (`X-Lamvmgr-Internal-Token`). The schedule is created after the MicroVM reaches Active (so a tick never races the provisioning→active transition) and deleted when the MicroVM leaves the running-idle world (terminate or suspend). Off Lambda (local development, and eventually a long-lived ECS Fargate + ALB deployment), `reconcileScheduler` holds no per-VM tick ownership at all: a single anti-entropy loop per process scans the entire ledger every `--probe-interval` and runs `runProbeTick` against every record it finds (a Kubernetes-controller-style reconcile). Avoiding the "only the process that launched a MicroVM ticks it" model means a tick never goes orphaned when its owning task dies mid-deployment or mid-scale-in — whichever process is alive on the next round picks up every record. When multiple processes are up at once, each round races a conditional write for a shared `TICK#ALL` lease item in the same table, and only the winner scans and reconciles (losers skip that round). Duplicate ticks are harmless — `probeScheduler`'s `Start`/`Stop` are simply no-ops here — correctness always comes from `runProbeTick`'s own claim-before-act invariants (`TransitionState`/`ClaimForTermination`/`ClaimIdleForSuspend`). See `my-local/PLAN-2026-07-11-reconcile-tick.md` for the design rationale.
- **Consumer — `App.runProbeTick`.** Each tick reads the MicroVM's AWS state and reconciles first: TERMINATED or vanished tears down the stale ledger record and schedule; SUSPENDED is left alone for native's own recovery (and DynamoDB TTL); transient states wait for the next tick. A RUNNING MicroVM is then evaluated for idle-timeout, branching on whether `Probe` is set:
  - **Probe-configured**: call the probe endpoint, observe Healthy/Busy, and update the ledger — Busy keeps it Active, Healthy moves it to Idle (recording the idle-streak start). This is how a MicroVM whose response has completed but whose background work continues is kept counted as busy.
  - **Probe-less**: read the ledger alone, never calling the MicroVM. An Active record is normally left to its own `ServeHTTP` completion, but one stale past `autoReleaseTimeout` (a crashed request that never released its claim — see [Auto-release](#concurrency-claim-before-act-and-the-version-token)) is reclaimed; an Idle record is evaluated for exit.

  Either way, once the idle streak reaches `idle-timeout` (or remaining lifetime drops below `drain-headroom`), the MicroVM is retired: claim-before-act, then terminate — or, for an image with `idle-timeout > 0`, `suspend-max > 0`, and enough remaining lifetime, suspend instead. A one-shot image (`idle-timeout: 0`) always terminates and is never suspended, even if `suspend-max > 0` is also set — one-shot means never reused.

`Probe` is per-image; the tick **interval** (`--probe-interval`, default `1m`) is a single application-wide option, not per-image. On Lambda it is normalized to what EventBridge Scheduler's `rate()` can drive (whole minutes, or `{15s, 20s, 30s}` below a minute; under 15s is rejected). When the effective interval is sub-minute, the schedule still fires at `rate(1 minute)` and `runProbeTickWithSubTicks` samples several times within one invocation. Off Lambda the interval is used as-is.

### The native idle policy as a safety valve

Every MicroVM is launched with a native `IdlePolicy` (`buildIdlePolicy`), but as a **backstop, not the primary mechanism**:

- `AutoResumeEnabled = false` — a request to a SUSPENDED MicroVM fails fast rather than auto-resuming; lamvmgr resumes explicitly, only via a won Tier 2 claim.
- `MaxIdleDurationSeconds = idle-timeout + 60s` — deliberately slower than lamvmgr's own tick, so it only fires if lamvmgr stops ticking (e.g. the process died). Probe traffic resets AWS's own idle timer, which is *desirable* here: while lamvmgr is alive the safety valve never fires.
- `SuspendedDurationSeconds = max(suspend-max, 60s)` — for an image with the Suspended stage, this *is* the mechanism that reclaims a MicroVM after `suspend-max`; for an image without it, it's the 60s floor that terminates a MicroVM that native suspended on lamvmgr's behalf after a crash.

Both native durations have a 60-second floor (AWS's own minimum for `MaxIdleDurationSeconds`).

## Configuration

Configuration is two-layered. CLI flags set the deploy-wide defaults (`LifecycleConfig` embedded into the CLI so kong parses each field as a `--default-*` flag). Each MicroVM image's AWS tags then override individual fields per-image: `ApplyTags` maps a tag like `lamvmgr:idle-timeout` onto the matching field. The tag↔field mapping is reflection-based (driven by a `lamvmgrtag` struct tag on each field) so that adding a field can't silently forget its tag wiring — `LifecycleConfig` is the most frequently changed part of the app.

Key fields: `IdleTimeout`, `SuspendMax`, `DrainHeadroom` (the three pipeline knobs), `Probe` / `ProbeEndpoint`, `MaxConcurrency`, `ExecutionRoleArn`, and `Trigger`. `Trigger` (`none` / `http`, default `none`) gates whether an incoming HTTP request may drive this image at all: only an image explicitly tagged `http` is reachable from `ServeHTTP`, checked right after config resolution and before any placement — an invalid value fails closed to `none`. This is purely an admission check on the current HTTP request; it does not alter any existing MicroVM.

## Concurrency control (MaxConcurrency)

`MaxConcurrency` (default `10000`) caps per-image concurrent executions with Lambda Reserved-Concurrency semantics: at the limit, `ServeHTTP` returns 429 with no queueing. The count is the ledger's in-flight records (derived from `List`); a value below 1 is treated as 1 with a warning. The count/acquire pair is intentionally not atomic — the same best-effort TOCTOU window Lambda's own concurrency accounting tolerates — minimized by registering a fresh MicroVM's record as soon as its ID is known.

## File layout

| File | Responsibility |
|---|---|
| `cli.go` | CLI parsing (kong), dependency wiring (`CLI.Run`) |
| `lamvmgr.go` | The `App`: `ServeHTTP`, placement (`acquireMicrovm`), lifecycle operations, `buildIdlePolicy` |
| `config.go` | `LifecycleConfig` and per-field AWS-tag overrides (`ApplyTags`) |
| `lambdamicrovms_client.go` | AWS Lambda MicroVMs API client interface and image-name resolution |
| `consumer.go` | The tick's work (`runProbeTick`) and the `probeScheduler` interface |
| `probe.go` | Calling a MicroVM's probe endpoint (`callProbe`) |
| `store.go` | The `vmLedger` interface (the DynamoDB VM-state ledger) and its implementation |
| `scheduler_client.go` | Lambda-side `probeScheduler` (`eventBridgeProbeScheduler`) |
| `reconcile.go` | Non-Lambda `probeScheduler` (`reconcileScheduler`, the ledger-scan-driven anti-entropy loop) |

See each exported symbol's GoDoc for detailed behavior.
