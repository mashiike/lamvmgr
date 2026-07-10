package lamvmgr

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// localProbeScheduler implements probeScheduler via a time.Ticker goroutine
// per MicroVM ID, for non-Lambda (local) runs. Each tick's p.run call is
// bounded by a context.WithTimeout deadline of p.interval, so a hung probe
// endpoint delays rather than permanently blocks the ticker goroutine.
//
// rootCtx: this type's entire responsibility is supervising background
// goroutines whose lifetime tracks App.Run's lifetime, so — as a narrow,
// deliberate exception to ~/.claude/rules/go.md's "don't store
// context.Context in a struct field" rule — it holds the ctx it was
// constructed with (inside Run, not NewApp) for exactly that purpose. App
// itself does not hold a raw ctx field. Start's ctx parameter matches
// probeScheduler's shape but is not used to derive the ticker goroutine's
// lifetime: Start is called from within a single HTTP request's handling
// (acquireMicrovm), and that request's context ends long before the ticker
// should stop.
type localProbeScheduler struct {
	rootCtx  context.Context
	interval time.Duration
	run      func(context.Context, probeTick) (bool, error)

	mu      sync.Mutex
	entries map[string]context.CancelFunc
}

// newLocalProbeScheduler returns a localProbeScheduler whose ticker
// goroutines call run every interval until rootCtx is canceled. run's bool
// result (App.runProbeTick's stopped) is ignored here: a stopped probe's
// next run call simply rediscovers the same state, and the ticker goroutine
// itself is torn down via Stop/StopAll, not by run's return value.
func newLocalProbeScheduler(rootCtx context.Context, interval time.Duration, run func(context.Context, probeTick) (bool, error)) *localProbeScheduler {
	return &localProbeScheduler{
		rootCtx:  rootCtx,
		interval: interval,
		run:      run,
		entries:  make(map[string]context.CancelFunc),
	}
}

// Start implements probeScheduler. It is a no-op if microvmID is already
// tracked; otherwise it launches a goroutine calling run every interval
// until Stop(microvmID, ...) is called or rootCtx ends.
func (p *localProbeScheduler) Start(ctx context.Context, imageName, microvmID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if _, ok := p.entries[microvmID]; ok {
		return nil
	}

	tickCtx, cancel := context.WithCancel(p.rootCtx)
	p.entries[microvmID] = cancel
	go p.loop(tickCtx, probeTick{ImageName: imageName, MicrovmID: microvmID})
	return nil
}

// loop calls p.run every p.interval until ctx is done. Each call is bounded
// by a child context with a p.interval deadline, so a probe endpoint that
// hangs cannot block the loop past the next tick.
func (p *localProbeScheduler) loop(ctx context.Context, tick probeTick) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tickCtx, cancel := context.WithTimeout(ctx, p.interval)
			if _, err := p.run(tickCtx, tick); err != nil {
				slog.ErrorContext(ctx, "local probe tick failed", "microvm_id", tick.MicrovmID, "error", err)
			}
			cancel()
		}
	}
}

// Stop implements probeScheduler.
func (p *localProbeScheduler) Stop(ctx context.Context, microvmID string) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if cancel, ok := p.entries[microvmID]; ok {
		cancel()
		delete(p.entries, microvmID)
	}
	return nil
}

// StopAll implements probeScheduler by canceling every tracked goroutine
// (App.Run shutdown).
func (p *localProbeScheduler) StopAll() {
	p.mu.Lock()
	defer p.mu.Unlock()

	for id, cancel := range p.entries {
		cancel()
		delete(p.entries, id)
	}
}
