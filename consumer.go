package lamvmgr

//go:generate go run go.uber.org/mock/mockgen -source=consumer.go -destination=consumer_mock_test.go -package=lamvmgr

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms"
	"github.com/aws/aws-sdk-go-v2/service/lambdamicrovms/types"
)

// probeScheduler decides *when* runProbeTick fires for a given MicroVM,
// without knowing what a tick does — the Producer half of the sweep
// Producer/Consumer split described in docs/ja/design.md.
// eventBridgeProbeScheduler backs it with per-VM EventBridge Schedules on
// Lambda; reconcileScheduler backs it off Lambda with a single anti-entropy
// loop that sweeps every ledger record each round instead of tracking
// individual MicroVMs, making Start/Stop no-ops for that implementation
// (see reconcileScheduler's own doc comment).
type probeScheduler interface {
	// Start begins periodic ticking for microvmID (running imageName).
	// Called once after a MicroVM is acquired for an image that needs a tick —
	// cfg.Probe set, or a positive cfg.IdleTimeout (see
	// startProbingIfConfigured) — since runProbeTick needs a tick either way
	// (see its own doc comment). Idempotent: a second Start for an
	// already-enabled microvmID is a no-op.
	Start(ctx context.Context, imageName, microvmID string) error

	// Stop ends periodic ticking for microvmID, once it is confirmed
	// terminated/missing or no longer needs a tick (e.g. it was suspended). It
	// always tears the schedule down fully rather than disabling it: a
	// disabled schedule never fires again, which loses the tick that detects a
	// native terminate and reconciles the ledger. A MicroVM later resumed by
	// MicroVM Selection Tier 2 placement gets a fresh schedule from
	// resumeMicrovm's startProbingIfConfigured, so a full teardown never
	// leaves state a later Start depends on.
	Stop(ctx context.Context, microvmID string) error

	// StopAll cancels every locally-tracked background worker (App.Run
	// shutdown). A no-op for eventBridgeProbeScheduler: schedules are AWS
	// resources with their own lifecycle, not in-process goroutines.
	StopAll()
}

// probeTick is the Producer→Consumer payload: the JSON carried by an
// EventBridge Schedule's Target.Input (Lambda mode) identifying which
// MicroVM a tick is for; passed directly in-process by reconcileScheduler
// (no serialization needed there), one per vmRecord its ScanAll surfaces.
type probeTick struct {
	ImageName string `json:"image_name"`
	MicrovmID string `json:"microvm_id"`
}

// lifecycleManaged reports whether cfg wants any tick-driven lifecycle
// management at all. False only for the probe-less, IdleTimeout<=0
// combination — a deliberate one-shot escape hatch (run to completion,
// reclaimed only by the ledger's own TTL or the platform's own max
// lifetime), not an oversight. Shared by startProbingIfConfigured (skip
// starting a tick for such an image) and runProbeTick (skip acting on a
// record surfaced by a caller — the reconcile loop — that ticks every
// ledger record regardless of whether a tick was ever started for it).
func lifecycleManaged(cfg *LifecycleConfig) bool {
	return cfg.Probe != nil || *cfg.IdleTimeout > 0
}

// runProbeTick is the Consumer: one tick's full work, called identically
// whether triggered by a Lambda invocation (via runProbeTickWithSubTicks) or
// by reconcileScheduler's anti-entropy loop. stopped reports whether ticking
// ended (MicroVM terminated, gone, or reconciled as orphaned) so
// runProbeTickWithSubTicks knows to stop looping early instead of
// re-discovering the same state on its next sub-tick.
//
// GetMicrovm's result is reconciled against AWS's actual state before any
// idle-timeout evaluation, regardless of whether tick.MicrovmID's image is
// probe-configured or probe-less:
//
//   - TERMINATED, or a ResourceNotFoundException from GetMicrovm itself
//     (the MicroVM no longer exists at all): this tick's vmRecord and
//     probeScheduler entry are stale, so both are torn down (see
//     stopProbing).
//   - SUSPENDED: left alone unconditionally. A legitimate suspend (the
//     idle-timeout suspend transition, via claimAndSuspendIdle) is already
//     reflected in the ledger and recovers via MicroVM Selection Tier 2
//     placement (acquireSuspendedMicrovm) or the ledger's TTL. An orphan
//     (AWS's own native idle policy safety valve — see buildIdlePolicy —
//     suspended a MicroVM lamvmgr never intended to keep tracking) is
//     reclaimed by native's own SuspendedDurationSeconds, which eventually
//     terminates it
//     — the next tick's GetMicrovm then observes TERMINATED or a
//     ResourceNotFoundException and reconciles it via stopProbing above.
//     Never terminated directly from here: doing so used to race with a
//     MicroVM Selection Tier 2 resume in flight for the same MicroVM.
//   - PENDING/SUSPENDING/TERMINATING (transient): neither reconciled nor
//     evaluated for idle-timeout this tick; the next tick re-checks.
//   - RUNNING: first checked against the ledger for a vmStateTerminating
//     record left behind by an earlier claimAndTerminate whose
//     TerminateMicrovm call failed — that retry (via claimAndTerminate
//     again) happens before idle-timeout evaluation, not after, so a record
//     already claimed for termination can never be observed and
//     transitioned back to active/idle first. Otherwise, proceeds to
//     idle-timeout evaluation, branching on whether cfg.Probe is set —
//     runProbeDrivenTick calls the probe endpoint to observe Healthy/Busy;
//     runProbeLessTick reads the ledger's State/LastActivity alone, without
//     ever calling the MicroVM. Both share idleShouldTerminate's trigger
//     condition and retireIdle's disposition (terminate or suspend),
//     including claimAndTerminate's and claimAndSuspendIdle's shared
//     claim-before-act invariant.
//
// cfg.IdleTimeout, cfg.DrainHeadroom, and cfg.SuspendMax are assumed non-nil:
// NewApp guarantees the defaults are set, and ApplyTags never replaces a
// non-nil base value with a nil override (the same guarantee createAuthToken
// relies on for AuthTokenTTL).
//
// If !lifecycleManaged(cfg), this returns immediately without touching AWS
// or the ledger at all: a probe-less, IdleTimeout<=0 image is a deliberate
// one-shot escape hatch, and a caller that ticks every ledger record
// regardless of whether startProbingIfConfigured ever started a tick for it
// (the reconcile loop) must not newly subject such a record to idle
// eviction.
func (a *App) runProbeTick(ctx context.Context, tick probeTick) (stopped bool, err error) {
	cfg, imageArn, err := a.configs.Get(ctx, tick.ImageName)
	if err != nil {
		return false, fmt.Errorf("resolve lifecycle config for %s: %w", tick.ImageName, err)
	}
	if !lifecycleManaged(cfg) {
		return true, nil
	}

	out, err := a.client.GetMicrovm(ctx, &lambdamicrovms.GetMicrovmInput{
		MicrovmIdentifier: aws.String(tick.MicrovmID),
	})
	if err != nil {
		if isMicrovmNotFoundErr(err) {
			slog.DebugContext(ctx, "probe tick: microvm no longer exists, reconciling", "microvm_id", tick.MicrovmID)
			return true, a.stopProbing(ctx, imageArn, tick.MicrovmID)
		}
		return false, fmt.Errorf("get microvm %s: %w", tick.MicrovmID, err)
	}

	switch out.State {
	case types.MicrovmStateRunning:
	case types.MicrovmStateTerminated:
		slog.DebugContext(ctx, "probe tick: microvm terminated, reconciling", "microvm_id", tick.MicrovmID)
		return true, a.stopProbing(ctx, imageArn, tick.MicrovmID)
	case types.MicrovmStateSuspended:
		slog.DebugContext(ctx, "probe tick: microvm is suspended, leaving it for native's own recovery", "microvm_id", tick.MicrovmID)
		return false, nil
	default:
		slog.DebugContext(ctx, "probe tick: microvm is in a transient state, trying again next tick", "microvm_id", tick.MicrovmID, "state", out.State)
		return false, nil
	}

	rec, ok, err := a.ledger.Get(ctx, imageArn, tick.MicrovmID)
	if err != nil {
		return false, fmt.Errorf("get vm record for %s: %w", tick.MicrovmID, err)
	}
	// Checked ahead of the probe/probe-less dispatch below, not after: this
	// is what drives the retry of a terminate left incomplete by an earlier
	// tick (routing it back into claimAndTerminate). updateIdleState's own
	// vmStateTerminating guard is a separate concern — it only prevents a
	// concurrent tick's claim, landing mid-callProbe, from reviving this
	// record; it never re-invokes claimAndTerminate itself. A missing record
	// is also stopped here, mirroring runProbeLessTick's own !ok handling,
	// since the probe-driven branch below has no record-missing stop path of
	// its own.
	if !ok {
		slog.DebugContext(ctx, "probe tick: no vm record, stopping tick", "microvm_id", tick.MicrovmID)
		return true, a.stopProbing(ctx, imageArn, tick.MicrovmID)
	}
	if rec.State == vmStateTerminating {
		return a.claimAndTerminate(ctx, imageArn, tick.MicrovmID, rec, "probe tick: retried terminating microvm")
	}

	if cfg.Probe != nil {
		return a.runProbeDrivenTick(ctx, imageArn, tick.MicrovmID, cfg, aws.ToString(out.Endpoint))
	}
	return a.runProbeLessTick(ctx, imageArn, tick.MicrovmID, cfg)
}

// runProbeDrivenTick is runProbeTick's branch for a probe-configured image
// (cfg.Probe set): calls the probe endpoint to observe Healthy/Busy,
// updates the ledger accordingly (see updateIdleState), and retires the
// MicroVM once idleShouldTerminate says its idle streak has earned exit (see
// retireIdle for the terminate-vs-suspend disposition).
func (a *App) runProbeDrivenTick(ctx context.Context, imageArn, microvmID string, cfg *LifecycleConfig, endpoint string) (stopped bool, err error) {
	resp, err := a.callProbe(ctx, microvmID, endpoint, cfg)
	if err != nil {
		return false, fmt.Errorf("probe %s: %w", microvmID, err)
	}
	slog.InfoContext(ctx, "probe tick: checked microvm status", "microvm_id", microvmID, "status", resp.Status, "busy", resp.Status == probeStatusHealthyBusy)

	rec, err := a.updateIdleState(ctx, imageArn, microvmID, resp, time.Now())
	if err != nil {
		return false, fmt.Errorf("update idle state for %s: %w", microvmID, err)
	}
	now := time.Now()
	if !idleShouldTerminate(rec, cfg, now) {
		return false, nil
	}
	return a.retireIdle(ctx, imageArn, microvmID, rec, cfg, now, "probe tick")
}

// autoReleaseTimeout bounds how long a vmStateActive record may sit without a
// state transition before runProbeLessTick treats it as stale and reclaims it.
// A probe-less MicroVM that dies mid-request (or whose process is killed) never
// runs finishProbeLessRequest to release its active claim, so without this it
// would hold a MaxConcurrency slot until the record's 8h TTL. The value is
// AWS Lambda's 15-minute max execution time plus margin.
const autoReleaseTimeout = 20 * time.Minute

// runProbeLessTick is runProbeTick's branch for a probe-less image
// (cfg.Probe unset): reads microvmID's vmRecord directly, without ever
// calling the MicroVM itself. A missing record means this tick's
// probeScheduler entry outlived its vmRecord (see stopProbing), so tracking
// is torn down. A vmStateActive record is left alone unless its idle streak
// (now - rec.LastActivity) has exceeded autoReleaseTimeout, in which case it
// is treated as stale — its owning process died without ever releasing the
// claim — and reclaimed via claimAndTerminate; a concurrent claimant that
// already moved the record on wins that race, so this call just backs off
// (stopped=false, err=nil) instead. A vmStateIdle record is retired once
// idleShouldTerminate says its idle streak (measured from ServeHTTP's
// finishProbeLessRequest, which sets LastActivity when the MicroVM goes
// idle) has earned exit — see retireIdle for the terminate-vs-suspend
// disposition.
func (a *App) runProbeLessTick(ctx context.Context, imageArn, microvmID string, cfg *LifecycleConfig) (stopped bool, err error) {
	rec, ok, err := a.ledger.Get(ctx, imageArn, microvmID)
	if err != nil {
		return false, fmt.Errorf("get vm record for %s: %w", microvmID, err)
	}
	if !ok {
		slog.DebugContext(ctx, "probe-less tick: no vm record, stopping tick", "microvm_id", microvmID)
		return true, a.stopProbing(ctx, imageArn, microvmID)
	}

	now := time.Now()
	if rec.State == vmStateActive {
		if now.Sub(rec.LastActivity) <= autoReleaseTimeout {
			return false, nil
		}
		return a.claimAndTerminate(ctx, imageArn, microvmID, rec, "probe-less tick: released stale active microvm", "active_since", rec.LastActivity, "elapsed", now.Sub(rec.LastActivity))
	}

	if !idleShouldTerminate(rec, cfg, now) {
		return false, nil
	}
	return a.retireIdle(ctx, imageArn, microvmID, rec, cfg, now, "probe-less tick")
}

// idleShouldTerminate reports whether rec — already observed to be
// vmStateIdle — has earned exit from idle standby on this tick: either its
// idle streak (now - rec.LastActivity) has reached cfg.IdleTimeout (the
// shared idle-timeout trigger for retireIdle's terminate and suspend
// dispositions alike), or its remaining lifetime before
// microvmMaxLifetimeSeconds (see remainingLifetime) has dropped below
// cfg.DrainHeadroom (the early-retirement leg — the same guard
// acquireIdleMicrovm applies before ever handing this MicroVM to a new
// request, so a MicroVM that would fail that guard isn't instead left idle
// indefinitely). false for anything other than vmStateIdle: only an idle
// MicroVM is ever an exit candidate here.
//
// Earning exit doesn't by itself mean termination: retireIdle decides
// whether the actual disposition is terminate or suspend (for an image with
// a positive cfg.SuspendMax and enough remaining lifetime).
func idleShouldTerminate(rec vmRecord, cfg *LifecycleConfig, now time.Time) bool {
	if rec.State != vmStateIdle {
		return false
	}
	if now.Sub(rec.LastActivity) >= *cfg.IdleTimeout {
		return true
	}
	return remainingLifetime(now, rec.CreatedAt) < *cfg.DrainHeadroom
}

// retireIdle is idleShouldTerminate's disposition step, shared by
// runProbeDrivenTick and runProbeLessTick, once rec has earned exit from
// idle standby: a positive cfg.IdleTimeout together with cfg.SuspendMax > 0
// and rec's remaining lifetime still clearing cfg.DrainHeadroom hands off to
// claimAndSuspendIdle; otherwise — cfg.SuspendMax == 0, the early-retirement
// leg (see idleShouldTerminate's own doc comment), or a one-shot image
// (cfg.IdleTimeout == 0, never reused — see docs/en/design.md) —
// claimAndTerminate is used instead, since suspending for reuse a MicroVM
// that is about to be reclaimed, or that must never be reused, buys nothing.
func (a *App) retireIdle(ctx context.Context, imageArn, microvmID string, rec vmRecord, cfg *LifecycleConfig, now time.Time, logPrefix string) (stopped bool, err error) {
	if *cfg.IdleTimeout > 0 && *cfg.SuspendMax > 0 && remainingLifetime(now, rec.CreatedAt) >= *cfg.DrainHeadroom {
		suspendedDuration := max(*cfg.SuspendMax, nativeSuspendedDurationSeconds*time.Second)
		expiresAt := now.Add(suspendedDuration + suspendedRecordTTLMargin).Unix()
		return a.claimAndSuspendIdle(ctx, imageArn, microvmID, rec.Version, expiresAt, logPrefix+": suspended idle microvm", "idle_since", rec.LastActivity, "remaining_lifetime", remainingLifetime(now, rec.CreatedAt))
	}
	return a.claimAndTerminate(ctx, imageArn, microvmID, rec, logPrefix+": terminated idle microvm", "idle_since", rec.LastActivity, "remaining_lifetime", remainingLifetime(now, rec.CreatedAt))
}

// claimAndTerminate is runProbeTick's terminate path, shared by retireIdle's
// idle-timeout disposition, runProbeLessTick's stale-active auto-release,
// and runProbeTick's own vmStateTerminating retry (see its doc comment). It
// enforces the claim-before-act invariant: vmLedger.ClaimForTermination's
// exclusive claim on microvmID's record (still rec.State at rec.Version,
// transitioning it to vmStateTerminating) must succeed before
// TerminateMicrovm is ever issued. A concurrent caller that already moved
// the same MicroVM on (bumping its version) wins that race every time: this
// call then just backs off (stopped=false, err=nil) rather than terminating
// a MicroVM that claim no longer describes. Calling this again on a record
// already rec.State == vmStateTerminating is expected and safe: the caller
// passes rec.State/rec.Version straight through as the claim's expected
// State/Version, so ClaimForTermination just re-affirms the same
// vmStateTerminating transition and bumps Version again.
//
// A successful claim leaves the record in vmStateTerminating — not deleted —
// so a TerminateMicrovm failure leaves it there for a later tick to retry
// this same call against, instead of the MicroVM silently surviving
// untracked. isMicrovmNotFoundErr is treated as a successful terminate: a
// concurrent tick (or a previous, unacknowledged attempt) may have already
// terminated this MicroVM, and re-issuing TerminateMicrovm against an
// already-gone MicrovmIdentifier only fails with that same error again.
// Once TerminateMicrovm has (effectively) succeeded, the record is deleted
// unconditionally: by this point the MicroVM is confirmed gone from AWS's
// side, so the record's current State no longer matters and deleting it is
// correct regardless. A later claimant racing for the same record — this
// call's own ClaimForTermination doesn't rule that out — either finds it
// already gone (Delete is a no-op then) or claims and deletes it itself,
// idempotently; only the probeScheduler entry is torn down afterward, not
// the fuller stopProbing, whose own Delete call would be redundant. Like
// stopProbing, this Delete failure is best-effort — logged, relying on
// DynamoDB TTL to reap the record — so it never blocks the prober.Stop call
// that follows.
func (a *App) claimAndTerminate(ctx context.Context, imageArn, microvmID string, rec vmRecord, logMsg string, logArgs ...any) (stopped bool, err error) {
	if err := a.ledger.ClaimForTermination(ctx, imageArn, microvmID, rec.State, rec.Version); err != nil {
		if errors.Is(err, errVMRecordClaimLost) {
			slog.InfoContext(ctx, "microvm was claimed by a concurrent caller before termination could win the race, backing off", "microvm_id", microvmID)
			return false, nil
		}
		return false, fmt.Errorf("claim microvm %s for termination: %w", microvmID, err)
	}

	if _, err := a.client.TerminateMicrovm(ctx, &lambdamicrovms.TerminateMicrovmInput{
		MicrovmIdentifier: aws.String(microvmID),
	}); err != nil && !isMicrovmNotFoundErr(err) {
		return false, fmt.Errorf("terminate microvm %s: %w", microvmID, err)
	}
	slog.InfoContext(ctx, logMsg, append([]any{"microvm_id", microvmID}, logArgs...)...)

	if err := a.ledger.Delete(ctx, imageArn, microvmID); err != nil {
		slog.WarnContext(ctx, "delete vm record failed, relying on DynamoDB TTL to clean it up", "microvm_id", microvmID, "error", err)
	}
	if err := a.prober.Stop(ctx, microvmID); err != nil {
		return false, fmt.Errorf("stop prober for %s: %w", microvmID, err)
	}
	return true, nil
}

// suspendedRecordTTLMargin is added to a suspended vmRecord's native suspend
// window (see buildIdlePolicy's SuspendedDurationSeconds) to derive its
// shortened ExpiresAt, so an orphaned suspended record — one whose MicroVM
// AWS's native idle policy already reclaimed, with no tick left to observe it
// (see claimAndSuspendIdle) — is reaped by DynamoDB TTL near the end of its
// real life instead of lingering to the 8h microvmMaxLifetimeSeconds cap. The
// margin keeps the record available a little past the window so a MicroVM
// Selection Tier 2 resume racing the boundary still finds it.
const suspendedRecordTTLMargin = 15 * time.Minute

// claimAndSuspendIdle is retireIdle's idle-timeout suspend path, used
// instead of claimAndTerminate once cfg.SuspendMax is positive
// and microvmID has at least cfg.DrainHeadroom of remaining lifetime. It
// enforces the same claim-before-act invariant as claimAndTerminate:
// vmLedger.ClaimIdleForSuspend's exclusive claim on microvmID's record (still
// vmStateIdle at expectedVersion) must succeed before SuspendMicrovm is ever
// issued. A concurrent acquireIdleMicrovm that already claimed the same
// MicroVM for MicroVM Selection Tier 1 reuse (bumping its version) wins that
// race every time: this call then just backs off (stopped=false, err=nil)
// rather than suspending a MicroVM a fresh request now depends on.
// expiresAt is retireIdle's shortened ExpiresAt for the record (see
// suspendedRecordTTLMargin), passed straight through to
// vmLedger.ClaimIdleForSuspend.
//
// This suspend transition leaves the record in place as a MicroVM Selection
// Tier 2 placement candidate (acquireSuspendedMicrovm) — a different purpose
// from ClaimForTermination's own vmStateTerminating transition, which marks
// the record for deletion once TerminateMicrovm confirms the MicroVM is
// gone. The existing decision to always delete this MicroVM's schedule on
// suspend (see probeScheduler.Stop) still holds: recovery from
// cfg.SuspendMax overrun is delegated entirely to AWS's own native idle
// policy (see buildIdlePolicy), not to a further lamvmgr-driven tick.
func (a *App) claimAndSuspendIdle(ctx context.Context, imageArn, microvmID, expectedVersion string, expiresAt int64, logMsg string, logArgs ...any) (stopped bool, err error) {
	if err := a.ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, expectedVersion, expiresAt); err != nil {
		if errors.Is(err, errVMRecordClaimLost) {
			slog.InfoContext(ctx, "probe tick: idle microvm was claimed for reuse before suspend could win the race, backing off", "microvm_id", microvmID)
			return false, nil
		}
		return false, fmt.Errorf("claim idle microvm %s for suspend: %w", microvmID, err)
	}

	if _, err := a.client.SuspendMicrovm(ctx, &lambdamicrovms.SuspendMicrovmInput{
		MicrovmIdentifier: aws.String(microvmID),
	}); err != nil {
		return false, fmt.Errorf("suspend microvm %s: %w", microvmID, err)
	}
	slog.InfoContext(ctx, logMsg, append([]any{"microvm_id", microvmID}, logArgs...)...)

	if err := a.prober.Stop(ctx, microvmID); err != nil {
		return false, fmt.Errorf("stop prober for %s: %w", microvmID, err)
	}
	return true, nil
}

// isMicrovmNotFoundErr reports whether err is the
// types.ResourceNotFoundException GetMicrovm returns once a MicroVM ID no
// longer exists at all (as opposed to existing but TERMINATED) — runProbeTick
// treats both the same way (see its own doc comment).
func isMicrovmNotFoundErr(err error) bool {
	var e *types.ResourceNotFoundException
	return errors.As(err, &e)
}

// runProbeTickWithSubTicks runs runProbeTick for tick, then — if
// a.probeSubTickInterval is set (the effective ProbeInterval that Run
// resolved via normalizeEventBridgeProbeInterval is sub-minute) — again
// every probeSubTickInterval for the remainder of the EventBridge
// schedule's whole-minute rate, so idle detection samples faster than
// EventBridge Scheduler's rate() floor allows within a single Lambda
// invocation. Only handleProbeTick (the Lambda-invoked path) calls this;
// reconcileScheduler's loop already fires at the exact configured interval
// and calls runProbeTick directly.
//
// Looping stops as soon as a call reports ticking stopped (MicroVM
// terminated, gone, or reconciled as orphaned): further calls this
// invocation would just rediscover the same state. Errors are logged, not
// surfaced, matching handleProbeTick's existing fire-and-forget contract
// with EventBridge Scheduler's asynchronous Invoke.
func (a *App) runProbeTickWithSubTicks(ctx context.Context, tick probeTick) {
	stopped, err := a.runProbeTick(ctx, tick)
	if err != nil {
		slog.ErrorContext(ctx, "probe tick failed", "microvm_id", tick.MicrovmID, "error", err)
	}
	if stopped || a.probeSubTickInterval <= 0 {
		return
	}

	remaining := int(time.Minute/a.probeSubTickInterval) - 1
	ticker := time.NewTicker(a.probeSubTickInterval)
	defer ticker.Stop()
	for range remaining {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		stopped, err := a.runProbeTick(ctx, tick)
		if err != nil {
			slog.ErrorContext(ctx, "probe tick failed", "microvm_id", tick.MicrovmID, "error", err)
		}
		if stopped {
			return
		}
	}
}

// stopProbing removes microvmID's vmRecord for imageArn — which both stops
// tracking it as idle and drops it out of the in-flight count acquireMicrovm
// derives from vmLedger.List, in one operation — then stops its
// probeScheduler entry. Used by runProbeTick's reconcile
// exit paths (microvm terminated, gone, or its vmRecord already missing);
// the terminate path uses claimAndTerminate instead, whose claim already
// deletes the record.
//
// The Delete failure is logged, not propagated: recordTableTTLAttribute (see
// ensureTable) expires any record left behind, so it doesn't need to block
// stopping the scheduler itself.
func (a *App) stopProbing(ctx context.Context, imageArn, microvmID string) error {
	if err := a.ledger.Delete(ctx, imageArn, microvmID); err != nil {
		slog.WarnContext(ctx, "delete vm record failed, relying on DynamoDB TTL to clean it up", "microvm_id", microvmID, "error", err)
	}
	return a.prober.Stop(ctx, microvmID)
}

// updateIdleState observes microvmID's current vmRecord and applies the
// Healthy/HealthyBusy transition against a.ledger conditioned on that
// observation (see vmLedger.TransitionState), rather than pushed through by
// retrying: a concurrent AcquireIdle, AcquireSuspended,
// ClaimForTermination, or ClaimIdleForSuspend that already moved this
// MicroVM on since it was observed here wins, and this tick's transition is
// abandoned rather than overwriting it (errVMRecordClaimLost). A record
// already vmStateTerminating when observed here is likewise left untouched —
// runProbeTick's own intercept only catches this ahead of the call that led
// here; a concurrent tick's claim landing while that call was in flight
// still has to be caught again on this side. Returns the record's
// post-update state: a zero vmRecord (its State is "", never vmStateIdle) if
// the MicroVM is HealthyBusy, its vmRecord no longer exists, is already
// vmStateTerminating, or its transition was abandoned; the current vmRecord
// — including the idle streak's start time in LastActivity and the Version
// idleShouldTerminate/retireIdle need — if Healthy and the transition into
// idle went through.
//
// A HealthyBusy transition failure other than errVMRecordClaimLost is
// logged, not propagated: recordTableTTLAttribute (see ensureTable) expires
// any record left behind regardless. On the Healthy path,
// resp.TimeOfLastUpdate — when the /ping contract reports it — takes
// precedence over the record's own LastActivity as the idle streak's start
// time; TransitionState itself only sets LastActivity when actually
// transitioning into idle from a different state, so passing the resolved
// value here as its now argument reproduces that precedence.
func (a *App) updateIdleState(ctx context.Context, imageArn, microvmID string, resp probeResponse, now time.Time) (vmRecord, error) {
	rec, ok, err := a.ledger.Get(ctx, imageArn, microvmID)
	if err != nil {
		return vmRecord{}, fmt.Errorf("get vm record for %s: %w", microvmID, err)
	}
	if !ok {
		return vmRecord{}, nil
	}
	// runProbeTick's own vmStateTerminating intercept only guards a single
	// tick's linear flow: a concurrent tick can still claim this record for
	// termination while callProbe above is in flight, so it must be
	// rechecked here too or a HealthyBusy/Healthy observation would revive it.
	if rec.State == vmStateTerminating {
		return vmRecord{}, nil
	}

	if resp.Status == probeStatusHealthyBusy {
		if err := a.ledger.TransitionState(ctx, imageArn, microvmID, rec.State, vmStateActive, rec.Version, now); err != nil && !errors.Is(err, errVMRecordClaimLost) {
			slog.WarnContext(ctx, "clear idle state failed, relying on DynamoDB TTL to clean it up", "microvm_id", microvmID, "error", err)
		}
		return vmRecord{}, nil
	}

	idleSince := now
	if resp.TimeOfLastUpdate != nil {
		idleSince = time.Unix(*resp.TimeOfLastUpdate, 0)
	}
	if err := a.ledger.TransitionState(ctx, imageArn, microvmID, rec.State, vmStateIdle, rec.Version, idleSince); err != nil {
		if errors.Is(err, errVMRecordClaimLost) {
			return vmRecord{}, nil
		}
		return vmRecord{}, fmt.Errorf("set idle state for %s: %w", microvmID, err)
	}

	rec, ok, err = a.ledger.Get(ctx, imageArn, microvmID)
	if err != nil {
		return vmRecord{}, fmt.Errorf("get vm record for %s: %w", microvmID, err)
	}
	if !ok {
		return vmRecord{}, fmt.Errorf("vm record for %s not found right after set state", microvmID)
	}
	return rec, nil
}
