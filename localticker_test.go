package lamvmgr

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestLocalProbeScheduler(t *testing.T) {
	t.Parallel()

	t.Run("Start calls run repeatedly at interval, Stop ends it", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var mu sync.Mutex
		var ticks []probeTick
		done := make(chan struct{})
		run := func(context.Context, probeTick) (bool, error) {
			mu.Lock()
			defer mu.Unlock()
			ticks = append(ticks, probeTick{})
			if len(ticks) == 3 {
				close(done)
			}
			return false, nil
		}

		sched := newLocalProbeScheduler(ctx, time.Millisecond, run)
		if err := sched.Start(context.Background(), "api", "vm-1"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for at least 3 ticks")
		}

		if err := sched.Stop(context.Background(), "vm-1"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		mu.Lock()
		countAfterStop := len(ticks)
		mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		if len(ticks) != countAfterStop {
			t.Errorf("tick count grew after Stop: %d -> %d", countAfterStop, len(ticks))
		}
	})

	t.Run("a second Start for the same microvmID is a no-op", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		run := func(context.Context, probeTick) (bool, error) { return false, nil }

		sched := newLocalProbeScheduler(ctx, time.Hour, run)
		if err := sched.Start(ctx, "api", "vm-1"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := sched.Start(ctx, "api", "vm-1"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		sched.mu.Lock()
		n := len(sched.entries)
		sched.mu.Unlock()
		if n != 1 {
			t.Errorf("entries = %d, want 1 (second Start should be a no-op)", n)
		}
	})

	t.Run("Stop on an untracked microvmID is a no-op", func(t *testing.T) {
		t.Parallel()
		sched := newLocalProbeScheduler(context.Background(), time.Hour, func(context.Context, probeTick) (bool, error) { return false, nil })
		if err := sched.Stop(context.Background(), "never-started"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("StopAll cancels every tracked goroutine", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		run := func(context.Context, probeTick) (bool, error) { return false, nil }
		sched := newLocalProbeScheduler(ctx, time.Hour, run)
		if err := sched.Start(ctx, "api", "vm-1"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := sched.Start(ctx, "api", "vm-2"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		sched.StopAll()

		sched.mu.Lock()
		defer sched.mu.Unlock()
		if len(sched.entries) != 0 {
			t.Errorf("entries = %d, want 0 after StopAll", len(sched.entries))
		}
	})

	t.Run("run is called with a ctx deadline bounded by interval", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		interval := 20 * time.Millisecond
		deadlines := make(chan time.Time, 1)
		run := func(ctx context.Context, _ probeTick) (bool, error) {
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Error("run's ctx has no deadline")
			}
			select {
			case deadlines <- deadline:
			default:
			}
			return false, nil
		}

		sched := newLocalProbeScheduler(ctx, interval, run)
		if err := sched.Start(context.Background(), "api", "vm-1"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		var deadline time.Time
		select {
		case deadline = <-deadlines:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for a tick")
		}

		if remaining := time.Until(deadline); remaining <= 0 || remaining > interval {
			t.Errorf("deadline remaining = %v, want in (0, %v]", remaining, interval)
		}
	})

	t.Run("canceling rootCtx stops ticking without an explicit Stop", func(t *testing.T) {
		t.Parallel()
		rootCtx, cancelRoot := context.WithCancel(context.Background())
		tickCh := make(chan struct{}, 10)
		run := func(context.Context, probeTick) (bool, error) {
			tickCh <- struct{}{}
			return false, nil
		}

		sched := newLocalProbeScheduler(rootCtx, time.Millisecond, run)
		if err := sched.Start(context.Background(), "api", "vm-1"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		select {
		case <-tickCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the first tick")
		}
		cancelRoot()

		time.Sleep(10 * time.Millisecond)
	drain:
		for {
			select {
			case <-tickCh:
			default:
				break drain
			}
		}
		select {
		case <-tickCh:
			t.Error("received a tick after rootCtx was canceled")
		case <-time.After(20 * time.Millisecond):
		}
	})
}
