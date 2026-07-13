package lamvmgr

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.uber.org/mock/gomock"
)

func TestReconcileScheduler_round(t *testing.T) {
	t.Parallel()

	t.Run("wins the lease: runs once per scanned record, deriving ImageName from each record's arn", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().ClaimTick(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
		ledger.EXPECT().ScanAll(gomock.Any()).Return([]vmRecord{
			{PK: imagePK("arn:aws:lambda:us-east-1:123456789012:microvm-image:api"), SK: vmSK("vm-1")},
			{PK: imagePK("arn:aws:lambda:us-east-1:123456789012:microvm-image:api"), SK: vmSK("vm-2")},
		}, nil)

		var mu sync.Mutex
		var got []probeTick
		run := func(_ context.Context, tick probeTick) (bool, error) {
			mu.Lock()
			defer mu.Unlock()
			got = append(got, tick)
			return false, nil
		}

		s := newReconcileScheduler(context.Background(), ledger, time.Hour, run)
		defer s.StopAll()
		s.round(context.Background())

		mu.Lock()
		defer mu.Unlock()
		want := map[string]bool{"vm-1": true, "vm-2": true}
		if len(got) != len(want) {
			t.Fatalf("got %d ticks, want %d: %v", len(got), len(want), got)
		}
		for _, tick := range got {
			if tick.ImageName != "api" {
				t.Errorf("tick.ImageName = %q, want %q", tick.ImageName, "api")
			}
			if !want[tick.MicrovmID] {
				t.Errorf("unexpected tick.MicrovmID = %q", tick.MicrovmID)
			}
			delete(want, tick.MicrovmID)
		}
	})

	t.Run("claims the lease with a ttl of interval plus the clock-skew margin", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		const interval = 20 * time.Second
		ledger.EXPECT().ClaimTick(gomock.Any(), gomock.Any(), gomock.Any(), interval+reconcileTickLeaseMargin).Return(false, nil)

		s := newReconcileScheduler(context.Background(), ledger, interval, func(context.Context, probeTick) (bool, error) {
			t.Fatal("run must not be called when the round loses the lease claim")
			return false, nil
		})
		defer s.StopAll()
		s.round(context.Background())
	})

	t.Run("a record whose arn can't be parsed into an image name is skipped, not passed to run", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().ClaimTick(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
		ledger.EXPECT().ScanAll(gomock.Any()).Return([]vmRecord{
			{PK: imagePK("not-an-arn"), SK: vmSK("vm-1")},
		}, nil)

		run := func(context.Context, probeTick) (bool, error) {
			t.Fatal("run must not be called for a record with an unparseable arn")
			return false, nil
		}

		s := newReconcileScheduler(context.Background(), ledger, time.Hour, run)
		defer s.StopAll()
		s.round(context.Background())
	})

	t.Run("loses the lease: neither ScanAll nor run is called", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().ClaimTick(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, nil)

		run := func(context.Context, probeTick) (bool, error) {
			t.Fatal("run must not be called when the round loses the lease claim")
			return false, nil
		}

		s := newReconcileScheduler(context.Background(), ledger, time.Hour, run)
		defer s.StopAll()
		s.round(context.Background())
	})

	t.Run("ClaimTick error: neither ScanAll nor run is called", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().ClaimTick(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(false, errors.New("boom"))

		run := func(context.Context, probeTick) (bool, error) {
			t.Fatal("run must not be called when ClaimTick itself errors")
			return false, nil
		}

		s := newReconcileScheduler(context.Background(), ledger, time.Hour, run)
		defer s.StopAll()
		s.round(context.Background())
	})

	t.Run("ScanAll error: run is not called", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().ClaimTick(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
		ledger.EXPECT().ScanAll(gomock.Any()).Return(nil, errors.New("boom"))

		run := func(context.Context, probeTick) (bool, error) {
			t.Fatal("run must not be called when ScanAll errors")
			return false, nil
		}

		s := newReconcileScheduler(context.Background(), ledger, time.Hour, run)
		defer s.StopAll()
		s.round(context.Background())
	})

	t.Run("a failing run for one record doesn't stop the others in the same round", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)
		ledger.EXPECT().ClaimTick(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(true, nil)
		ledger.EXPECT().ScanAll(gomock.Any()).Return([]vmRecord{
			{PK: imagePK("arn:aws:lambda:us-east-1:123456789012:microvm-image:api"), SK: vmSK("vm-fails")},
			{PK: imagePK("arn:aws:lambda:us-east-1:123456789012:microvm-image:api"), SK: vmSK("vm-ok")},
		}, nil)

		var mu sync.Mutex
		called := map[string]bool{}
		run := func(_ context.Context, tick probeTick) (bool, error) {
			mu.Lock()
			defer mu.Unlock()
			called[tick.MicrovmID] = true
			if tick.MicrovmID == "vm-fails" {
				return false, errors.New("boom")
			}
			return false, nil
		}

		s := newReconcileScheduler(context.Background(), ledger, time.Hour, run)
		defer s.StopAll()
		s.round(context.Background())

		mu.Lock()
		defer mu.Unlock()
		if !called["vm-fails"] || !called["vm-ok"] {
			t.Errorf("called = %v, want both vm-fails and vm-ok", called)
		}
	})
}

func TestReconcileScheduler_StartStop(t *testing.T) {
	t.Parallel()

	t.Run("Start and Stop are no-ops that never touch the ledger", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)

		s := newReconcileScheduler(context.Background(), ledger, time.Hour, func(context.Context, probeTick) (bool, error) { return false, nil })
		defer s.StopAll()

		if err := s.Start(context.Background(), "api", "vm-1"); err != nil {
			t.Errorf("Start: unexpected error: %v", err)
		}
		if err := s.Stop(context.Background(), "vm-1"); err != nil {
			t.Errorf("Stop: unexpected error: %v", err)
		}
	})
}

func TestReconcileScheduler_loop(t *testing.T) {
	t.Parallel()

	t.Run("StopAll ends the loop: no further rounds run afterward", func(t *testing.T) {
		t.Parallel()
		ctrl := gomock.NewController(t)
		ledger := NewMockvmLedger(ctrl)

		var mu sync.Mutex
		claims := 0
		done := make(chan struct{})
		ledger.EXPECT().ClaimTick(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).DoAndReturn(
			func(context.Context, string, time.Time, time.Duration) (bool, error) {
				mu.Lock()
				defer mu.Unlock()
				claims++
				if claims == 3 {
					close(done)
				}
				return false, nil
			},
		).AnyTimes()

		s := newReconcileScheduler(context.Background(), ledger, time.Millisecond, func(context.Context, probeTick) (bool, error) { return false, nil })

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for at least 3 rounds")
		}

		s.StopAll()

		mu.Lock()
		countAtStop := claims
		mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		if claims != countAtStop {
			t.Errorf("claim count grew after StopAll: %d -> %d", countAtStop, claims)
		}
	})
}
