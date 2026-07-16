package lamvmgr

import (
	"context"
	"log/slog"
	"time"

	"github.com/oklog/ulid/v2"
	"golang.org/x/sync/errgroup"
)

// reconcileConcurrency bounds how many run calls a single reconcile round
// makes in parallel, so a Scan returning many records doesn't fire an
// unbounded burst of concurrent probe/AWS/DynamoDB calls in one round.
const reconcileConcurrency = 16

// reconcileTickLeaseMargin is a clock-skew safety margin only: a round's
// actual duration is already bounded to the tick interval by
// reconcileScheduler's own per-round context.WithTimeout, so this doesn't
// need to absorb a slow round — just clock drift between processes racing
// for the lease.
const reconcileTickLeaseMargin = 30 * time.Second

// reconcileScheduler implements probeScheduler for non-Lambda runs (local
// dev today, ECS Fargate + ALB later) by replacing per-binding tick
// ownership with a single anti-entropy loop: every interval, it attempts
// envLedger.ClaimTick's TICK#ALL lease, and only the round's winner calls
// envLedger.ScanAll and runs `run` (App.runProbeTick) against every record —
// Kubernetes-controller-style reconciliation against the ledger as ground
// truth, rather than a goroutine owned by whichever process happened to
// launch a given binding's MicroVM. That per-VM-goroutine model
// (localProbeScheduler, which this replaces) is what let a tick go orphaned
// when its owning task died mid-deployment, leaving a stale ledger record
// unreconciled.
//
// Duplicate ticks across processes racing for the same round are expected
// and harmless: run's own claim-before-act invariants (TransitionState,
// MarkLost) absorb them at the cost of extra AWS/DynamoDB calls, never
// correctness. The TICK#ALL lease exists purely to avoid paying that cost
// every round.
//
// Start and Stop are no-ops: unlike eventBridgeProbeScheduler, this type
// never tracks per-binding state — a freshly CreateBinding-d envRecord is
// already reconcile-visible on the very next round via ScanAll, and a
// record that stops existing or transitions away simply stops appearing in
// it. Only StopAll does anything: it cancels the loop goroutine
// newReconcileScheduler started and blocks until it, and any round in
// flight, has finished.
type reconcileScheduler struct {
	ledger   envLedger
	interval time.Duration
	run      func(context.Context, probeTick) (bool, error)
	ownerID  string
	cancel   context.CancelFunc
	done     chan struct{}
}

// newReconcileScheduler starts the reconcile loop goroutine immediately —
// unlike localProbeScheduler, ticking here is not tied to any particular
// binding's lifecycle, so there is exactly one loop for the process's whole
// run. ownerID is generated fresh per process and must stay stable for the
// process's lifetime: ClaimTick's same-owner renewal branch relies on it to
// tell a live leader's next round apart from a rival's claim attempt.
func newReconcileScheduler(rootCtx context.Context, ledger envLedger, interval time.Duration, run func(context.Context, probeTick) (bool, error)) *reconcileScheduler {
	ctx, cancel := context.WithCancel(rootCtx)
	s := &reconcileScheduler{
		ledger:   ledger,
		interval: interval,
		run:      run,
		ownerID:  ulid.Make().String(),
		cancel:   cancel,
		done:     make(chan struct{}),
	}
	go s.loop(ctx)
	return s
}

// loop runs one round immediately, then every s.interval thereafter, until
// ctx is done. The immediate round matters because this loop's reconcile
// pass is what notices an on-vm-loss or a native suspend for any binding
// this process inherited at startup (see runProbeTick) — without it, a
// freshly started process would leave up to one full interval (the default
// is 1 minute) during which a proxied request against such a binding still
// gets dispatched to a MicroVM that's already gone. Each round is bounded
// by a child context with an s.interval deadline, so a round that can't
// finish within one tick interval doesn't delay the next one indefinitely.
func (s *reconcileScheduler) loop(ctx context.Context) {
	defer close(s.done)
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	runRound := func() {
		roundCtx, cancel := context.WithTimeout(ctx, s.interval)
		s.round(roundCtx)
		cancel()
	}
	runRound()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runRound()
		}
	}
}

// round claims the TICK#ALL lease and, only if won, scans the ledger and
// reconciles every record. Bounded to reconcileConcurrency in-flight run
// calls at once; each call's error is logged individually and never
// propagated, so one failing tick can't cancel its siblings mid-round.
func (s *reconcileScheduler) round(ctx context.Context) {
	now := time.Now()
	won, err := s.ledger.ClaimTick(ctx, s.ownerID, now, s.interval+reconcileTickLeaseMargin)
	if err != nil {
		slog.ErrorContext(ctx, "reconcile: claim tick lease failed", "error", err)
		return
	}
	if !won {
		slog.InfoContext(ctx, "reconcile: lost tick lease to another owner this round, skipping")
		return
	}

	recs, err := s.ledger.ScanAll(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "reconcile: scan all env records failed", "error", err)
		return
	}
	slog.InfoContext(ctx, "reconcile: won tick lease, reconciling scanned records", "record_count", len(recs))

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(reconcileConcurrency)
	for _, rec := range recs {
		tick := probeTick{Name: rec.name()}
		g.Go(func() error {
			if _, err := s.run(gCtx, tick); err != nil {
				slog.ErrorContext(gCtx, "reconcile: probe tick failed", "name", tick.Name, "error", err)
			}
			return nil
		})
	}
	_ = g.Wait()
}

// Start implements probeScheduler. A no-op: see reconcileScheduler's own
// doc comment.
func (s *reconcileScheduler) Start(context.Context, string) error { return nil }

// Stop implements probeScheduler. A no-op: see reconcileScheduler's own
// doc comment.
func (s *reconcileScheduler) Stop(context.Context, string) error { return nil }

// StopAll implements probeScheduler by canceling the loop goroutine and
// blocking until it returns, so a round already in flight when StopAll is
// called is drained rather than left running against a canceled context
// after StopAll has returned.
func (s *reconcileScheduler) StopAll() {
	s.cancel()
	<-s.done
}
