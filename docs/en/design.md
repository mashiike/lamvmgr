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
| Idle | RUNNING | **yes (MicroVM Selection Tier 1)** | Warm standby; reusable at zero start cost |
| Suspended | SUSPENDED | **yes (MicroVM Selection Tier 2)** | Snapshotted; only exists for images with `suspend-max > 0` |
| Terminating | RUNNING (retiring) | no | Claimed for termination; waiting on `TerminateMicrovm` to complete |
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

1. **Concurrency gate (before any MicroVM Selection Tier).** Count the image's in-flight MicroVMs (records in Provisioning or Active, derived from one ledger `List`). If already at `MaxConcurrency`, return a 429 sentinel with no queueing. The gate precedes every MicroVM Selection Tier because a MicroVM Selection Tier 1 idle→active claim also adds to in-flight.
2. **MicroVM Selection Tier 1 — reuse an idle MicroVM (~0s).** List Idle records, drop those failing the `drain-headroom` guard, and try the one with the *least* remaining lifetime first (old MicroVMs are used up before new ones). Winning is a conditional idle→active update; a lost race falls through to the next candidate. Skipped entirely when `idle-timeout: 0`.
3. **MicroVM Selection Tier 2 — resume a suspended MicroVM (~1s).** Only for images with `suspend-max > 0`. Same candidate selection and guard as MicroVM Selection Tier 1; the exclusive suspended→active claim must win before `ResumeMicrovm` is issued. A candidate that fails to resume (native already reclaimed it, or it never reaches RUNNING) drops its now-stale record and falls through.
4. **MicroVM Selection Tier 3 — fresh launch (~2s).** `RunMicrovm`, register the ledger record, wait for RUNNING, mark it Active, and start its tick.

MicroVM Selection Tiers 1 and 2 both resolve via a conditional write against the ledger record: only the side that wins it actually touches the MicroVM. When a request and a tick target the same MicroVM at once, exactly one of them proceeds.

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
| `Version` | Optimistic-concurrency token — a fresh ULID on every write (see [Concurrency](#concurrency)) |
| `ExpiresAt` | DynamoDB TTL: `CreatedAt` + 8h for most records, shortened to the suspend window for a Suspended one (restored to `CreatedAt` + 8h on a MicroVM Selection Tier 2 resume); a self-healing backstop against a leaked record |

The logical state is reconstructed as *AWS state × ledger record*: the ledger holds only what AWS doesn't (the logical `State`, timestamps), while the AWS state is read from the control plane on each tick. The `vmLedger` interface exposes exactly the operations the placement and tick paths need, and the write discipline is matched to each operation's contract rather than uniform:

- **`Register`** — create a Provisioning record, guarded by `attribute_not_exists` (nothing to compare a version against on creation).
- **`SetState`** — transition a record the caller already owns (just registered or just claimed), guarded by an optimistic version check and retried on conflict. A no-op if the record no longer exists — it never recreates a vanished record.
- **`TransitionState`** — the tick's observation-conditioned transition (active↔idle): a conditional move that *gives up* on a version mismatch rather than retrying, so a tick never overwrites a state a concurrent claim just moved on from.
- **`AcquireIdle` / `AcquireSuspended`** — the MicroVM Selection Tier 1 / MicroVM Selection Tier 2 claims: conditional idle→active / suspended→active updates. `AcquireSuspended` also restores the suspend-shortened `ExpiresAt` to `CreatedAt` + 8h.
- **`ClaimForTermination` / `ClaimIdleForSuspend`** — the tick's retirement claims: a conditional transition to Terminating (of a still-idle *or* stale-active record) / a conditional suspend (of a still-idle record). `ClaimForTermination` transitions rather than deletes, so a `TerminateMicrovm` that fails after the claim leaves the Terminating record in place for the next tick to re-affirm the same claim and retry. The ledger record is only deleted once `TerminateMicrovm` succeeds (or reports the MicroVM already gone).
- **`List`** — return every record for an image in one strongly consistent query; the caller derives the concurrency gate's in-flight count (Provisioning + Active) and each placement MicroVM Selection Tier's candidates (Idle / Suspended) from that single snapshot.

The in-flight count is simply the number of records in Provisioning or Active. Idle and Suspended records are warm/parked and are not counted — the same semantics as Lambda not counting a warm sandbox.

### Concurrency

The ledger is the single source of truth for a MicroVM's logical state, and every mutation goes through a conditional write against it before any AWS resource is touched. This means placement (MicroVM Selection Tier 1/2) and a tick's retirement can race for the same MicroVM without either ever proxying to — or tearing down — the other's winner.

**Auto-release.** A claim can be won and then lost to a crash — the process dies after marking a record Active but before finishing the request. An Active record that has gone `autoReleaseTimeout` (default 20m) without a state transition is treated as stale and reclaimed by the next tick, so a leaked lock never lingers forever.

## The tick

For a MicroVM that can go idle (`idle-timeout > 0`), lamvmgr drives a periodic tick, split Producer/Consumer:

- **Producer — `probeScheduler`.** On Lambda, `eventBridgeProbeScheduler` creates one EventBridge Schedule per MicroVM, which invokes the running Lambda; the invocation is interpreted as a request to lamvmgr's own internal API (`/internal/probe`), authenticated by a per-process token (`X-Lamvmgr-Internal-Token`). The schedule is created after the MicroVM reaches Active (so a tick never races the provisioning→active transition) and deleted when the MicroVM leaves the running-idle world (terminate or suspend). Off Lambda (local development, and eventually a long-lived ECS Fargate + ALB deployment), `reconcileScheduler` holds no per-VM tick ownership at all: a single loop per process scans the entire ledger every `--probe-interval` and runs `runProbeTick` against every record it finds. When multiple processes are up at once, each round races a conditional write for a shared lease item in the same table, and only the winner scans and reconciles that round (losers skip it).
- **Consumer — `App.runProbeTick`.** Each tick reads the MicroVM's AWS state and reconciles first: TERMINATED or vanished tears down the stale ledger record and schedule; SUSPENDED is left alone for native's own recovery (and DynamoDB TTL); transient states wait for the next tick. A RUNNING MicroVM whose ledger record is already Terminating (a previous claim's `TerminateMicrovm` call failed) retries that retirement directly, ahead of idle-timeout evaluation. Otherwise it is evaluated for idle-timeout, branching on whether `Probe` is set:
  - **Probe-configured**: call the probe endpoint, observe Healthy/Busy, and update the ledger — Busy keeps it Active, Healthy moves it to Idle (recording the idle-streak start). This is how a MicroVM whose response has completed but whose background work continues is kept counted as busy.
  - **Probe-less**: read the ledger alone, never calling the MicroVM. An Active record is normally left to its own `ServeHTTP` completion, but one stale past `autoReleaseTimeout` (a crashed request that never released its claim — see [Auto-release](#concurrency)) is reclaimed; an Idle record is evaluated for exit.

  Either way, once the idle streak reaches `idle-timeout` (or remaining lifetime drops below `drain-headroom`), the MicroVM is retired: claim-before-act, then terminate — or, for an image with `idle-timeout > 0`, `suspend-max > 0`, and enough remaining lifetime, suspend instead. A one-shot image (`idle-timeout: 0`) always terminates and is never suspended, even if `suspend-max > 0` is also set — one-shot means never reused.

`Probe` is per-image; the tick **interval** (`--probe-interval`, default `1m`) is a single application-wide option, not per-image. On Lambda it is normalized to what EventBridge Scheduler's `rate()` can drive (whole minutes, or `{15s, 20s, 30s}` below a minute; under 15s is rejected). When the effective interval is sub-minute, the schedule still fires at `rate(1 minute)` and `runProbeTickWithSubTicks` samples several times within one invocation. Off Lambda the interval is used as-is.

### The native idle policy as a safety valve

Every MicroVM is launched with a native `IdlePolicy` (`buildIdlePolicy`), but as a **backstop, not the primary mechanism**:

- `AutoResumeEnabled = false` — a request to a SUSPENDED MicroVM fails fast rather than auto-resuming; lamvmgr resumes explicitly, only via a won MicroVM Selection Tier 2 claim.
- `MaxIdleDurationSeconds = idle-timeout + 60s` — deliberately slower than lamvmgr's own tick, so it only fires if lamvmgr stops ticking (e.g. the process died). Probe traffic resets AWS's own idle timer, which is *desirable* here: while lamvmgr is alive the safety valve never fires.
- `SuspendedDurationSeconds = max(suspend-max, 60s)` — for an image with the Suspended stage, this *is* the mechanism that reclaims a MicroVM after `suspend-max`; for an image without it, it's the 60s floor that terminates a MicroVM that native suspended on lamvmgr's behalf after a crash.

Both native durations have a 60-second floor (AWS's own minimum for `MaxIdleDurationSeconds`).

## Configuration

Configuration is two-layered. CLI flags set the deploy-wide defaults (`LifecycleConfig` embedded into the CLI so kong parses each field as a `--default-*` flag). Each MicroVM image's AWS tags then override individual fields per-image: `ApplyTags` maps a tag like `lamvmgr:idle-timeout` onto the matching field.

Key fields: `IdleTimeout`, `SuspendMax`, `DrainHeadroom` (the three pipeline knobs), `Probe`, `MaxConcurrency`, `ExecutionRoleArn`, and `Trigger`. `Trigger` (`none` / `http`, default `none`) gates whether an incoming HTTP request may drive this image at all: only an image explicitly tagged `http` is reachable from `ServeHTTP`, checked right after config resolution and before any placement — an invalid value fails closed to `none`. This is purely an admission check on the current HTTP request; it does not alter any existing MicroVM.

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
