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

// probeScheduler decides *when* runProbeTick fires for a given binding,
// without knowing what a tick does — the Producer half of the sweep
// Producer/Consumer split described in docs/ja/design.md.
// eventBridgeProbeScheduler backs it with per-binding EventBridge Schedules
// on Lambda; reconcileScheduler backs it off Lambda with a single
// anti-entropy loop that sweeps every ledger record each round instead of
// tracking individual bindings, making Start/Stop no-ops for that
// implementation (see reconcileScheduler's own doc comment).
type probeScheduler interface {
	// Start begins periodic ticking for name's binding. Called once a
	// binding first reaches envStateRunning (see startProbing).
	// Idempotent: a second Start for an already-scheduled name is a no-op.
	Start(ctx context.Context, name string) error

	// Stop ends periodic ticking for name's binding, once its current
	// MicroVM is confirmed lost/gone or no longer needs a tick (e.g. it was
	// suspended). It always tears the schedule down fully rather than
	// disabling it: a disabled schedule never fires again, which loses the
	// tick that detects a native terminate. A binding later reprovisioned
	// or resumed gets a fresh schedule from startProbing, so a
	// full teardown never leaves state a later Start depends on. The
	// schedule is keyed by name, not by any particular MicroVM ID, so this
	// is safe to call across a MicrovmID change (on-vm-loss reprovision)
	// without orphaning the previous MicroVM's schedule — there never was
	// one; there is only ever one schedule per name.
	Stop(ctx context.Context, name string) error

	// StopAll cancels every locally-tracked background worker (App.Run
	// shutdown). A no-op for eventBridgeProbeScheduler: schedules are AWS
	// resources with their own lifecycle, not in-process goroutines.
	StopAll()
}

// probeTick is the Producer→Consumer payload: the JSON carried by an
// EventBridge Schedule's Target.Input (Lambda mode) identifying which
// binding a tick is for; passed directly in-process by reconcileScheduler
// (no serialization needed there), one per envRecord its ScanAll surfaces.
// Name alone is sufficient — runProbeTick reads the binding's current
// MicrovmID fresh from the ledger rather than trusting a value baked into
// the schedule payload at Start time, so a MicrovmID that changed since
// (on-vm-loss reprovision) is never stale here.
type probeTick struct {
	Name string `json:"name"`
}

// runProbeTick is the Consumer: one tick's full work, called identically
// whether triggered by a Lambda invocation (via runProbeTickWithSubTicks) or
// by reconcileScheduler's anti-entropy loop. stopped reports whether ticking
// ended (this binding's schedule was torn down) so runProbeTickWithSubTicks
// knows to stop looping early instead of re-discovering the same state on
// its next sub-tick.
//
// Phase 1 (this slice) gives this method a deliberately small job: reconcile
// the ledger against AWS's actual MicroVM state for a running/suspended
// binding, and nothing more. There is no lamvmgr-driven idle-timeout
// evaluation here — a bound MicroVM's native IdlePolicy (see
// buildIdlePolicy) is Phase 1's suspend driver, and a later phase is
// responsible for replacing it with an explicit last-access-driven
// decision. envStateProvisioning/envStateResuming bindings are being
// actively driven by whichever acquireMicrovm call claimed them (or are
// subject to that same call's own stale-takeover the next time a request
// arrives) — this tick never drives RunMicrovm/ResumeMicrovm itself, so it
// leaves both alone. envStateLost/envStateTerminating bindings have no
// current MicroVM to reconcile against (envStateTerminating is reserved for
// the Purge/TTL path, a later phase) so this tick leaves those alone too.
func (a *App) runProbeTick(ctx context.Context, tick probeTick) (stopped bool, err error) {
	rec, ok, err := a.ledger.Get(ctx, tick.Name)
	if err != nil {
		return false, fmt.Errorf("get env record for %s: %w", tick.Name, err)
	}
	if !ok {
		slog.DebugContext(ctx, "probe tick: no env record, stopping tick", "name", tick.Name)
		return true, a.prober.Stop(ctx, tick.Name)
	}

	switch rec.State {
	case envStateProvisioning, envStateResuming, envStateLost, envStateTerminating:
		return false, nil
	}

	out, err := a.client.GetMicrovm(ctx, &lambdamicrovms.GetMicrovmInput{
		MicrovmIdentifier: aws.String(rec.MicrovmID),
	})
	if err != nil {
		if isMicrovmNotFoundErr(err) {
			slog.DebugContext(ctx, "probe tick: microvm no longer exists, marking env lost", "name", tick.Name, "microvm_id", rec.MicrovmID)
			return true, a.markLostAndStopProbing(ctx, tick.Name, rec.MicrovmID)
		}
		return false, fmt.Errorf("get microvm %s: %w", rec.MicrovmID, err)
	}

	switch out.State {
	case types.MicrovmStateTerminated:
		slog.DebugContext(ctx, "probe tick: microvm terminated, marking env lost", "name", tick.Name, "microvm_id", rec.MicrovmID)
		return true, a.markLostAndStopProbing(ctx, tick.Name, rec.MicrovmID)
	case types.MicrovmStateSuspended:
		if rec.State != envStateRunning {
			// Already consistent (envStateSuspended). Retry prober.Stop
			// regardless: a previous reconcileNativeSuspend's own Stop call
			// may have failed even though its TransitionState succeeded,
			// which would otherwise leave this binding ticking forever with
			// nothing left to reconcile. Stop tolerates the schedule
			// already being gone, so retrying here is always safe.
			return true, a.prober.Stop(ctx, tick.Name)
		}
		return a.reconcileNativeSuspend(ctx, tick.Name, rec)
	case types.MicrovmStateRunning:
		return false, nil
	default:
		slog.DebugContext(ctx, "probe tick: microvm is in a transient state, trying again next tick", "name", tick.Name, "state", out.State)
		return false, nil
	}
}

// markLostAndStopProbing is runProbeTick's on-vm-loss reconciliation path:
// name's binding no longer has a live MicroVM (deadMicrovmID), so its
// envRecord is marked envStateLost (see envLedger.MarkLost — this never
// deletes the record: the environment name persists through the loss of
// any single MicroVM bound to it) and its schedule is torn down (nothing
// left to probe until a future acquireMicrovm call reprovisions it, per
// the binding's OnVMLoss policy). prober.Stop only runs once MarkLost has
// actually won: an errEnvRecordClaimLost (a concurrent ClaimForProvision
// already replaced deadMicrovmID — this tick just lost the race to notice
// the loss first, and the binding is already back in good hands with its
// own fresh schedule from that winner's own startProbing call) or any other
// MarkLost failure (e.g. a transient DynamoDB error — the record's state is
// left exactly as it was, still pointing at deadMicrovmID) both mean this
// call does not hold the authoritative claim on the record's current state,
// so it must not touch the schedule either way: the schedule is keyed by
// name, not by deadMicrovmID, so stopping it here could tear down a
// concurrent winner's live schedule, or orphan a still-RUNNING record that
// this call failed to actually mark lost, permanently — nothing else ever
// starts a new schedule for a binding that stays in envStateRunning.
func (a *App) markLostAndStopProbing(ctx context.Context, name, deadMicrovmID string) error {
	if err := a.ledger.MarkLost(ctx, name, deadMicrovmID); err != nil {
		if !errors.Is(err, errEnvRecordClaimLost) {
			slog.WarnContext(ctx, "mark env lost failed, relying on next tick to retry", "name", name, "error", err)
		}
		return nil
	}
	return a.prober.Stop(ctx, name)
}

// reconcileNativeSuspend is runProbeTick's Phase 1 suspend path: AWS's own
// native IdlePolicy has already suspended rec's MicroVM (the safety valve
// buildIdlePolicy configures every bound MicroVM with), so the ledger is
// brought into agreement — envStateRunning -> envStateSuspended — via the
// same claim-before-act TransitionState every other tick-driven reconcile
// uses. A concurrent claimant (e.g. a ResumeBinding that already won and is
// mid-resume) having moved rec on first is not an error: this call just
// backs off. Once the transition succeeds, this binding's schedule is torn
// down — nothing to probe while suspended; a future ResumeBinding recreates
// it via startProbing.
func (a *App) reconcileNativeSuspend(ctx context.Context, name string, rec envRecord) (stopped bool, err error) {
	if err := a.ledger.TransitionState(ctx, name, envStateRunning, envStateSuspended, rec.Version, time.Now()); err != nil {
		if errors.Is(err, errEnvRecordClaimLost) {
			return false, nil
		}
		return false, fmt.Errorf("transition env %s to suspended: %w", name, err)
	}
	slog.InfoContext(ctx, "probe tick: reconciled native suspend", "name", name)
	return true, a.prober.Stop(ctx, name)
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
// schedule's whole-minute rate, so on-vm-loss/native-suspend detection
// samples faster than EventBridge Scheduler's rate() floor allows within a
// single Lambda invocation. Only handleProbeTick (the Lambda-invoked path)
// calls this; reconcileScheduler's loop already fires at the exact
// configured interval and calls runProbeTick directly.
//
// Looping stops as soon as a call reports ticking stopped (this binding's
// schedule was torn down): further calls this invocation would just
// rediscover the same state. Errors are logged, not surfaced, matching
// handleProbeTick's existing fire-and-forget contract with EventBridge
// Scheduler's asynchronous Invoke.
func (a *App) runProbeTickWithSubTicks(ctx context.Context, tick probeTick) {
	stopped, err := a.runProbeTick(ctx, tick)
	if err != nil {
		slog.ErrorContext(ctx, "probe tick failed", "name", tick.Name, "error", err)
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
			slog.ErrorContext(ctx, "probe tick failed", "name", tick.Name, "error", err)
		}
		if stopped {
			return
		}
	}
}
