package lamvmgr

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/guregu/dynamo/v2"
)

// newTestDynamoEnvLedger returns a dynamoEnvLedger backed by a freshly
// created, uniquely-named table on dynamodb-local (see newTestTableDB),
// along with a binding name to use with it.
func newTestDynamoEnvLedger(t *testing.T) (*dynamoEnvLedger, string) {
	t.Helper()
	db, tableName := newTestTableDB(t)
	if err := ensureTable(context.Background(), db, tableName); err != nil {
		t.Fatalf("ensure table: %v", err)
	}
	return newDynamoEnvLedger(db.Table(tableName)), "preview-42"
}

// testLaunchSpec is a launchSpec fixture shared by tests that don't care
// about its exact contents, only that it round-trips.
var testLaunchSpec = launchSpec{ImageArn: "arn:aws:lambda:us-east-1:123456789012:microvm-image:api"}

func TestDynamoEnvLedger_CreateBindingGetRoundTrip(t *testing.T) {
	t.Parallel()
	ledger, name := newTestDynamoEnvLedger(t)
	ctx := context.Background()

	if _, ok, err := ledger.Get(ctx, name); err != nil {
		t.Fatalf("get before create: %v", err)
	} else if ok {
		t.Fatal("get before create: ok = true, want false")
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
		t.Fatalf("create binding: %v", err)
	}

	rec, ok, err := ledger.Get(ctx, name)
	if err != nil {
		t.Fatalf("get after create: %v", err)
	}
	if !ok {
		t.Fatal("get after create: ok = false, want true")
	}
	if rec.State != envStateProvisioning {
		t.Errorf("State = %q, want %q", rec.State, envStateProvisioning)
	}
	if rec.MicrovmID != "" {
		t.Errorf("MicrovmID = %q, want empty (unprovisioned)", rec.MicrovmID)
	}
	if rec.TransitionDeadline != 0 {
		t.Errorf("TransitionDeadline = %d, want 0 (already elapsed, so the first acquireMicrovm caller can drive the initial provision)", rec.TransitionDeadline)
	}
	if rec.OnVMLoss != OnVMLossGone {
		t.Errorf("OnVMLoss = %q, want %q", rec.OnVMLoss, OnVMLossGone)
	}
	if rec.LaunchSpec != testLaunchSpec {
		t.Errorf("LaunchSpec = %+v, want %+v", rec.LaunchSpec, testLaunchSpec)
	}
	if !rec.CreatedAt.Equal(now) {
		t.Errorf("CreatedAt = %v, want %v", rec.CreatedAt, now)
	}
	if rec.ExpiresAt != 0 {
		t.Errorf("ExpiresAt = %d, want 0 (unset — a sticky binding must not be TTL-reaped)", rec.ExpiresAt)
	}
}

func TestDynamoEnvLedger_CreateBinding_conflictsOnDuplicateName(t *testing.T) {
	t.Parallel()
	ledger, name := newTestDynamoEnvLedger(t)
	ctx := context.Background()
	now := time.Now().UTC()

	if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
		t.Fatalf("first create: %v", err)
	}
	if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err == nil {
		t.Fatal("second create: expected error, got nil (name uniqueness must be enforced)")
	}
}

func TestDynamoEnvLedger_SetState(t *testing.T) {
	t.Parallel()

	t.Run("transitions state, records microvmID/endpoint, and bumps the version", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		before, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get before set state: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateProvisioning, "vm-1", ""); err != nil {
			t.Fatalf("set state (record microvm id): %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateRunning, "", "vm-1.example.com"); err != nil {
			t.Fatalf("set state running: %v", err)
		}

		rec, ok, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if !ok {
			t.Fatal("get: ok = false, want true")
		}
		if rec.State != envStateRunning {
			t.Errorf("State = %q, want %q", rec.State, envStateRunning)
		}
		if rec.MicrovmID != "vm-1" {
			t.Errorf("MicrovmID = %q, want %q (unchanged by the empty-string call)", rec.MicrovmID, "vm-1")
		}
		if rec.Endpoint != "vm-1.example.com" {
			t.Errorf("Endpoint = %q, want %q", rec.Endpoint, "vm-1.example.com")
		}
		if rec.Version == before.Version {
			t.Errorf("Version = %q, want different from before SetState (%q)", rec.Version, before.Version)
		}
	})

	t.Run("an empty microvmID/endpoint leaves the stored values unchanged", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateProvisioning, "vm-1", "vm-1.example.com"); err != nil {
			t.Fatalf("set state: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateRunning, "", ""); err != nil {
			t.Fatalf("set state running: %v", err)
		}

		rec, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if rec.MicrovmID != "vm-1" {
			t.Errorf("MicrovmID = %q, want %q (unchanged)", rec.MicrovmID, "vm-1")
		}
		if rec.Endpoint != "vm-1.example.com" {
			t.Errorf("Endpoint = %q, want %q (unchanged)", rec.Endpoint, "vm-1.example.com")
		}
	})

	t.Run("transitioning to running clears TransitionDeadline back to 0", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
			t.Fatalf("claim for provision: %v", err)
		}

		if err := ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com"); err != nil {
			t.Fatalf("set state running: %v", err)
		}

		rec, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if rec.TransitionDeadline != 0 {
			t.Errorf("TransitionDeadline = %d, want 0 (cleared on reaching running)", rec.TransitionDeadline)
		}
	})

	t.Run("transitioning to a non-running state preserves the pending TransitionDeadline", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		deadline := now.Add(time.Minute).Unix()
		if err := ledger.ClaimForProvision(ctx, name, created.Version, deadline, now); err != nil {
			t.Fatalf("claim for provision: %v", err)
		}

		if err := ledger.SetState(ctx, name, envStateProvisioning, "vm-1", ""); err != nil {
			t.Fatalf("set state: %v", err)
		}

		rec, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if rec.TransitionDeadline != deadline {
			t.Errorf("TransitionDeadline = %d, want %d (unchanged; only reaching running clears it)", rec.TransitionDeadline, deadline)
		}
	})

	t.Run("is a no-op if the record was never created, rather than recreating it", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()

		if err := ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com"); err != nil {
			t.Fatalf("set state: %v", err)
		}

		if _, ok, err := ledger.Get(ctx, name); err != nil {
			t.Fatalf("get: %v", err)
		} else if ok {
			t.Fatal("get: ok = true, want false (SetState must not recreate a missing record)")
		}
	})

	t.Run("concurrent writers racing on the same record both eventually succeed via internal retry", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		before, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get before set state: %v", err)
		}

		errs := make(chan error, 2)
		for range 2 {
			go func() {
				errs <- ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com")
			}()
		}
		for range 2 {
			if err := <-errs; err != nil {
				t.Errorf("set state: %v", err)
			}
		}

		rec, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if rec.Version == before.Version {
			t.Errorf("Version = %q, want different from before the two set-states (%q)", rec.Version, before.Version)
		}
	})
}

func TestDynamoEnvLedger_ScanAll(t *testing.T) {
	t.Parallel()

	t.Run("returns every binding's record in a single scan", func(t *testing.T) {
		t.Parallel()
		ledger, _ := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, "env-1", testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create env-1: %v", err)
		}
		if err := ledger.CreateBinding(ctx, "env-2", testLaunchSpec, OnVMLossReprovision, now); err != nil {
			t.Fatalf("create env-2: %v", err)
		}

		recs, err := ledger.ScanAll(ctx)
		if err != nil {
			t.Fatalf("scan all: %v", err)
		}
		got := make(map[string]string, len(recs))
		for _, rec := range recs {
			got[rec.name()] = rec.OnVMLoss
		}
		want := map[string]string{"env-1": OnVMLossGone, "env-2": OnVMLossReprovision}
		if len(got) != len(want) {
			t.Fatalf("got %d records, want %d: %v", len(got), len(want), got)
		}
		for name, wantPolicy := range want {
			if got[name] != wantPolicy {
				t.Errorf("record %s OnVMLoss = %q, want %q", name, got[name], wantPolicy)
			}
		}
	})

	t.Run("empty when the table has no env records", func(t *testing.T) {
		t.Parallel()
		ledger, _ := newTestDynamoEnvLedger(t)

		recs, err := ledger.ScanAll(context.Background())
		if err != nil {
			t.Fatalf("scan all: %v", err)
		}
		if len(recs) != 0 {
			t.Errorf("len(recs) = %d, want 0", len(recs))
		}
	})

	t.Run("excludes the TICK#ALL lease item", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, time.Now().UTC()); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		if _, err := ledger.ClaimTick(ctx, "owner-1", time.Now(), time.Minute); err != nil {
			t.Fatalf("claim tick: %v", err)
		}

		recs, err := ledger.ScanAll(ctx)
		if err != nil {
			t.Fatalf("scan all: %v", err)
		}
		if len(recs) != 1 {
			t.Fatalf("len(recs) = %d, want 1 (the lease item must not appear): %v", len(recs), recs)
		}
	})

}

func TestDynamoEnvLedger_ClaimTick(t *testing.T) {
	t.Parallel()

	t.Run("first claim on an unclaimed lease succeeds", func(t *testing.T) {
		t.Parallel()
		ledger, _ := newTestDynamoEnvLedger(t)

		won, err := ledger.ClaimTick(context.Background(), "owner-1", time.Now(), time.Minute)
		if err != nil {
			t.Fatalf("claim tick: %v", err)
		}
		if !won {
			t.Error("won = false, want true")
		}
	})

	t.Run("same owner renews before the lease expires (regression: must not require expiry to reclaim)", func(t *testing.T) {
		t.Parallel()
		ledger, _ := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now()

		if _, err := ledger.ClaimTick(ctx, "owner-1", now, time.Minute); err != nil {
			t.Fatalf("first claim: %v", err)
		}
		won, err := ledger.ClaimTick(ctx, "owner-1", now.Add(time.Second), time.Minute)
		if err != nil {
			t.Fatalf("renewal claim: %v", err)
		}
		if !won {
			t.Error("won = false, want true (same owner must be able to renew before expiry)")
		}
	})

	t.Run("a different owner cannot claim while the lease is still live", func(t *testing.T) {
		t.Parallel()
		ledger, _ := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now()

		if _, err := ledger.ClaimTick(ctx, "owner-1", now, time.Minute); err != nil {
			t.Fatalf("owner-1 claim: %v", err)
		}
		won, err := ledger.ClaimTick(ctx, "owner-2", now.Add(time.Second), time.Minute)
		if err != nil {
			t.Fatalf("owner-2 claim: %v", err)
		}
		if won {
			t.Error("won = true, want false (a live lease held by another owner must not be claimable)")
		}
	})

	t.Run("a different owner can claim after the lease expires (failover)", func(t *testing.T) {
		t.Parallel()
		ledger, _ := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now()

		if _, err := ledger.ClaimTick(ctx, "owner-1", now, time.Second); err != nil {
			t.Fatalf("owner-1 claim: %v", err)
		}
		won, err := ledger.ClaimTick(ctx, "owner-2", now.Add(time.Hour), time.Minute)
		if err != nil {
			t.Fatalf("owner-2 claim: %v", err)
		}
		if !won {
			t.Error("won = false, want true (an expired lease must be claimable by a different owner)")
		}
	})
}

// createSuspended is a test helper driving name's binding from CreateBinding
// through to envStateSuspended with microvmID bound, via the same
// ClaimForProvision -> SetState(running) -> TransitionState(suspended) path
// acquireMicrovm/runProbeTick would, returning the record as of just after
// that suspend.
func createSuspended(t *testing.T, ledger *dynamoEnvLedger, name, microvmID string, now time.Time) envRecord {
	t.Helper()
	ctx := context.Background()
	if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
		t.Fatalf("create binding: %v", err)
	}
	created, _, err := ledger.Get(ctx, name)
	if err != nil {
		t.Fatalf("get after create: %v", err)
	}
	if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
		t.Fatalf("claim for provision: %v", err)
	}
	if err := ledger.SetState(ctx, name, envStateRunning, microvmID, microvmID+".example.com"); err != nil {
		t.Fatalf("set state running: %v", err)
	}
	running, _, err := ledger.Get(ctx, name)
	if err != nil {
		t.Fatalf("get after running: %v", err)
	}
	if err := ledger.TransitionState(ctx, name, envStateRunning, envStateSuspended, running.Version, now); err != nil {
		t.Fatalf("transition to suspended: %v", err)
	}
	suspended, _, err := ledger.Get(ctx, name)
	if err != nil {
		t.Fatalf("get after suspend: %v", err)
	}
	return suspended
}

func TestDynamoEnvLedger_ResumeBinding(t *testing.T) {
	t.Parallel()

	t.Run("transitions suspended to resuming, bumps version, and sets TransitionDeadline", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		now := time.Now().UTC().Truncate(time.Second)
		suspended := createSuspended(t, ledger, name, "vm-1", now)

		deadline := now.Add(30 * time.Second).Unix()
		if err := ledger.ResumeBinding(context.Background(), name, suspended.Version, deadline, now); err != nil {
			t.Fatalf("resume binding: %v", err)
		}

		got, ok, err := ledger.Get(context.Background(), name)
		if err != nil {
			t.Fatalf("get after resume claim: %v", err)
		}
		if !ok {
			t.Fatal("get after resume claim: ok = false, want true")
		}
		if got.State != envStateResuming {
			t.Errorf("State = %q, want %q", got.State, envStateResuming)
		}
		if got.Version == suspended.Version {
			t.Errorf("Version = %q, want different from before claiming (%q)", got.Version, suspended.Version)
		}
		if got.TransitionDeadline != deadline {
			t.Errorf("TransitionDeadline = %d, want %d", got.TransitionDeadline, deadline)
		}
		if got.MicrovmID != "vm-1" {
			t.Errorf("MicrovmID = %q, want %q (unchanged — same microvm is being resumed)", got.MicrovmID, "vm-1")
		}
	})

	t.Run("fails with errEnvRecordClaimLost when the version no longer matches", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		now := time.Now().UTC()
		suspended := createSuspended(t, ledger, name, "vm-1", now)

		err := ledger.ResumeBinding(context.Background(), name, suspended.Version+"-mismatch", now.Add(30*time.Second).Unix(), now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost", err)
		}
	})

	t.Run("fails with errEnvRecordClaimLost when the record is running, not suspended", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
			t.Fatalf("claim for provision: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com"); err != nil {
			t.Fatalf("set state running: %v", err)
		}
		running, _, _ := ledger.Get(ctx, name)

		err := ledger.ResumeBinding(ctx, name, running.Version, now.Add(30*time.Second).Unix(), now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost", err)
		}
	})

	t.Run("a stale resuming record (TransitionDeadline elapsed) can be re-claimed (stale-takeover)", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		now := time.Now().UTC()
		suspended := createSuspended(t, ledger, name, "vm-1", now)

		if err := ledger.ResumeBinding(context.Background(), name, suspended.Version, now.Add(-time.Second).Unix(), now); err != nil {
			t.Fatalf("first resume claim (immediately-elapsed deadline): %v", err)
		}
		resuming, _, err := ledger.Get(context.Background(), name)
		if err != nil {
			t.Fatalf("get after first claim: %v", err)
		}
		if resuming.State != envStateResuming {
			t.Fatalf("State = %q, want %q", resuming.State, envStateResuming)
		}

		takeoverDeadline := now.Add(30 * time.Second).Unix()
		if err := ledger.ResumeBinding(context.Background(), name, resuming.Version, takeoverDeadline, now.Add(time.Millisecond)); err != nil {
			t.Fatalf("stale-takeover resume claim: %v", err)
		}

		got, _, err := ledger.Get(context.Background(), name)
		if err != nil {
			t.Fatalf("get after takeover: %v", err)
		}
		if got.State != envStateResuming {
			t.Errorf("State = %q, want %q", got.State, envStateResuming)
		}
		if got.TransitionDeadline != takeoverDeadline {
			t.Errorf("TransitionDeadline = %d, want %d (advanced by the takeover)", got.TransitionDeadline, takeoverDeadline)
		}
	})

	t.Run("a resuming record whose TransitionDeadline has not yet elapsed cannot be re-claimed", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		now := time.Now().UTC()
		suspended := createSuspended(t, ledger, name, "vm-1", now)

		liveDeadline := now.Add(30 * time.Second).Unix()
		if err := ledger.ResumeBinding(context.Background(), name, suspended.Version, liveDeadline, now); err != nil {
			t.Fatalf("first resume claim: %v", err)
		}
		resuming, _, err := ledger.Get(context.Background(), name)
		if err != nil {
			t.Fatalf("get after first claim: %v", err)
		}

		// A second caller observing the same still-live resuming record must
		// not be able to re-claim it: this is what prevents a redundant
		// concurrent ResumeMicrovm from being driven while the first winner
		// is still within its own deadline.
		err = ledger.ResumeBinding(context.Background(), name, resuming.Version, now.Add(60*time.Second).Unix(), now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost (deadline still live)", err)
		}
	})

	t.Run("fails with errEnvRecordClaimLost when the record doesn't exist", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		now := time.Now()

		err := ledger.ResumeBinding(context.Background(), name, "nonexistent-version", now.Add(30*time.Second).Unix(), now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost", err)
		}
	})
}

// TestDynamoEnvLedger_ResumeBindingVsResumeBinding_singleWinner is the
// required concurrency regression test for resume serialization (the
// "急所"/critical point of this slice's concurrency model reversal): two
// concurrent ResumeBinding calls racing for the same suspended binding must
// produce exactly one winner, never both and never neither — otherwise two
// ResumeMicrovm calls would be driven for the same binding.
func TestDynamoEnvLedger_ResumeBindingVsResumeBinding_singleWinner(t *testing.T) {
	t.Parallel()

	for trial := range 20 {
		t.Run(fmt.Sprintf("trial %d", trial), func(t *testing.T) {
			t.Parallel()
			ledger, name := newTestDynamoEnvLedger(t)
			now := time.Now().UTC()
			suspended := createSuspended(t, ledger, name, "vm-1", now)

			var wg sync.WaitGroup
			var firstErr, secondErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				firstErr = ledger.ResumeBinding(context.Background(), name, suspended.Version, now.Add(30*time.Second).Unix(), now)
			}()
			go func() {
				defer wg.Done()
				secondErr = ledger.ResumeBinding(context.Background(), name, suspended.Version, now.Add(30*time.Second).Unix(), now)
			}()
			wg.Wait()

			firstWon := firstErr == nil
			secondWon := secondErr == nil
			if firstWon == secondWon {
				t.Fatalf("firstErr = %v, secondErr = %v: want exactly one nil", firstErr, secondErr)
			}
			if !firstWon && !errors.Is(firstErr, errEnvRecordClaimLost) {
				t.Errorf("firstErr = %v, want errEnvRecordClaimLost", firstErr)
			}
			if !secondWon && !errors.Is(secondErr, errEnvRecordClaimLost) {
				t.Errorf("secondErr = %v, want errEnvRecordClaimLost", secondErr)
			}

			got, ok, err := ledger.Get(context.Background(), name)
			if err != nil {
				t.Fatalf("get after race: %v", err)
			}
			if !ok || got.State != envStateResuming {
				t.Errorf("State = %q (ok=%v), want %q", got.State, ok, envStateResuming)
			}
		})
	}
}

func TestDynamoEnvLedger_ClaimForProvision(t *testing.T) {
	t.Parallel()

	t.Run("a freshly created binding (provisioning, TransitionDeadline 0) can be claimed immediately — no separate first-launch path needed", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		deadline := now.Add(60 * time.Second).Unix()
		if err := ledger.ClaimForProvision(ctx, name, created.Version, deadline, now); err != nil {
			t.Fatalf("claim for provision: %v", err)
		}

		got, ok, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after claim: %v", err)
		}
		if !ok {
			t.Fatal("get after claim: ok = false, want true")
		}
		if got.State != envStateProvisioning {
			t.Errorf("State = %q, want %q", got.State, envStateProvisioning)
		}
		if got.Version == created.Version {
			t.Errorf("Version = %q, want different from before claiming (%q)", got.Version, created.Version)
		}
		if got.TransitionDeadline != deadline {
			t.Errorf("TransitionDeadline = %d, want %d", got.TransitionDeadline, deadline)
		}
	})

	t.Run("a lost binding can be claimed for reprovision", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossReprovision, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
			t.Fatalf("initial claim: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com"); err != nil {
			t.Fatalf("set state running: %v", err)
		}
		if err := ledger.MarkLost(ctx, name, "vm-1"); err != nil {
			t.Fatalf("mark lost: %v", err)
		}
		lost, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after mark lost: %v", err)
		}

		deadline := now.Add(60 * time.Second).Unix()
		if err := ledger.ClaimForProvision(ctx, name, lost.Version, deadline, now); err != nil {
			t.Fatalf("reprovision claim: %v", err)
		}

		got, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after reprovision claim: %v", err)
		}
		if got.State != envStateProvisioning {
			t.Errorf("State = %q, want %q", got.State, envStateProvisioning)
		}
	})

	t.Run("fails with errEnvRecordClaimLost when the version no longer matches", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)

		err := ledger.ClaimForProvision(ctx, name, created.Version+"-mismatch", now.Add(time.Minute).Unix(), now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost", err)
		}
	})

	t.Run("fails with errEnvRecordClaimLost when the record is running", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
			t.Fatalf("initial claim: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com"); err != nil {
			t.Fatalf("set state running: %v", err)
		}
		running, _, _ := ledger.Get(ctx, name)

		err := ledger.ClaimForProvision(ctx, name, running.Version, now.Add(time.Minute).Unix(), now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost", err)
		}
	})

	// This is the regression test for the double-RunMicrovm hazard: without
	// ClaimForProvision advancing TransitionDeadline into the future on a
	// successful claim, a second caller observing the same still-provisioning
	// record (with the original CreateBinding's TransitionDeadline 0, never
	// updated) would treat it as stale and win a redundant claim, driving a
	// second RunMicrovm for the same binding.
	t.Run("claiming again immediately after a successful claim fails (TransitionDeadline was advanced, not left elapsed)", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(60*time.Second).Unix(), now); err != nil {
			t.Fatalf("first claim: %v", err)
		}
		provisioning, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after first claim: %v", err)
		}

		err = ledger.ClaimForProvision(ctx, name, provisioning.Version, now.Add(60*time.Second).Unix(), now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost (deadline still live, must not be claimable again)", err)
		}
	})

	t.Run("a stale provisioning record (TransitionDeadline elapsed) can be re-claimed (stale-takeover)", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(-time.Second).Unix(), now); err != nil {
			t.Fatalf("first claim (immediately-elapsed deadline): %v", err)
		}
		stale, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after first claim: %v", err)
		}

		takeoverDeadline := now.Add(60 * time.Second).Unix()
		if err := ledger.ClaimForProvision(ctx, name, stale.Version, takeoverDeadline, now.Add(time.Millisecond)); err != nil {
			t.Fatalf("stale-takeover claim: %v", err)
		}

		got, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after takeover: %v", err)
		}
		if got.TransitionDeadline != takeoverDeadline {
			t.Errorf("TransitionDeadline = %d, want %d (advanced by the takeover)", got.TransitionDeadline, takeoverDeadline)
		}
	})

	t.Run("fails with errEnvRecordClaimLost when the record doesn't exist", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		now := time.Now()

		err := ledger.ClaimForProvision(context.Background(), name, "nonexistent-version", now.Add(time.Minute).Unix(), now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost", err)
		}
	})
}

// TestDynamoEnvLedger_ClaimForProvisionVsClaimForProvision_singleWinner is
// ResumeBindingVsResumeBinding's counterpart for provisioning: two
// concurrent ClaimForProvision calls racing for the same lost binding must
// produce exactly one winner — otherwise two RunMicrovm calls would be
// driven for the same binding, breaking the 1-binding-1-MicroVM invariant.
func TestDynamoEnvLedger_ClaimForProvisionVsClaimForProvision_singleWinner(t *testing.T) {
	t.Parallel()

	for trial := range 20 {
		t.Run(fmt.Sprintf("trial %d", trial), func(t *testing.T) {
			t.Parallel()
			ledger, name := newTestDynamoEnvLedger(t)
			ctx := context.Background()
			now := time.Now().UTC()

			if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossReprovision, now); err != nil {
				t.Fatalf("create binding: %v", err)
			}
			created, _, _ := ledger.Get(ctx, name)
			if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
				t.Fatalf("initial claim: %v", err)
			}
			if err := ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com"); err != nil {
				t.Fatalf("set state running: %v", err)
			}
			if err := ledger.MarkLost(ctx, name, "vm-1"); err != nil {
				t.Fatalf("mark lost: %v", err)
			}
			lost, _, err := ledger.Get(ctx, name)
			if err != nil {
				t.Fatalf("get after mark lost: %v", err)
			}

			var wg sync.WaitGroup
			var firstErr, secondErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				firstErr = ledger.ClaimForProvision(ctx, name, lost.Version, now.Add(60*time.Second).Unix(), now)
			}()
			go func() {
				defer wg.Done()
				secondErr = ledger.ClaimForProvision(ctx, name, lost.Version, now.Add(60*time.Second).Unix(), now)
			}()
			wg.Wait()

			firstWon := firstErr == nil
			secondWon := secondErr == nil
			if firstWon == secondWon {
				t.Fatalf("firstErr = %v, secondErr = %v: want exactly one nil", firstErr, secondErr)
			}
			if !firstWon && !errors.Is(firstErr, errEnvRecordClaimLost) {
				t.Errorf("firstErr = %v, want errEnvRecordClaimLost", firstErr)
			}
			if !secondWon && !errors.Is(secondErr, errEnvRecordClaimLost) {
				t.Errorf("secondErr = %v, want errEnvRecordClaimLost", secondErr)
			}

			got, ok, err := ledger.Get(ctx, name)
			if err != nil {
				t.Fatalf("get after race: %v", err)
			}
			if !ok || got.State != envStateProvisioning {
				t.Errorf("State = %q (ok=%v), want %q", got.State, ok, envStateProvisioning)
			}
		})
	}
}

func TestDynamoEnvLedger_TransitionState(t *testing.T) {
	t.Parallel()

	t.Run("transitions running to suspended (native-suspend reconciliation) and bumps version", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
			t.Fatalf("claim for provision: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com"); err != nil {
			t.Fatalf("set state running: %v", err)
		}
		running, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		if err := ledger.TransitionState(ctx, name, envStateRunning, envStateSuspended, running.Version, now); err != nil {
			t.Fatalf("transition running to suspended: %v", err)
		}

		got, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after transition: %v", err)
		}
		if got.State != envStateSuspended {
			t.Errorf("State = %q, want %q", got.State, envStateSuspended)
		}
		if got.Version == running.Version {
			t.Errorf("Version = %q, want different from before transitioning (%q)", got.Version, running.Version)
		}
	})

	t.Run("fails with errEnvRecordClaimLost when the version no longer matches", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		rec, _, _ := ledger.Get(ctx, name)

		err := ledger.TransitionState(ctx, name, envStateProvisioning, envStateRunning, rec.Version+"-mismatch", now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost", err)
		}
	})

	t.Run("fails with errEnvRecordClaimLost when the record is no longer in fromState", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		rec, _, _ := ledger.Get(ctx, name)

		err := ledger.TransitionState(ctx, name, envStateRunning, envStateSuspended, rec.Version, now)
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost (record is provisioning, not running)", err)
		}
	})
}

func TestDynamoEnvLedger_MarkLost(t *testing.T) {
	t.Parallel()

	t.Run("transitions to lost, clears MicrovmID/Endpoint, and does not delete the record", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossReprovision, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
			t.Fatalf("claim for provision: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com"); err != nil {
			t.Fatalf("set state running: %v", err)
		}
		before, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get before mark lost: %v", err)
		}

		if err := ledger.MarkLost(ctx, name, "vm-1"); err != nil {
			t.Fatalf("mark lost: %v", err)
		}

		got, ok, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after mark lost: %v", err)
		}
		if !ok {
			t.Fatal("get after mark lost: ok = false, want true (the environment name persists through the loss of its microvm)")
		}
		if got.State != envStateLost {
			t.Errorf("State = %q, want %q", got.State, envStateLost)
		}
		if got.MicrovmID != "" {
			t.Errorf("MicrovmID = %q, want empty", got.MicrovmID)
		}
		if got.Endpoint != "" {
			t.Errorf("Endpoint = %q, want empty", got.Endpoint)
		}
		if got.OnVMLoss != OnVMLossReprovision {
			t.Errorf("OnVMLoss = %q, want %q (preserved)", got.OnVMLoss, OnVMLossReprovision)
		}
		if got.Version == before.Version {
			t.Errorf("Version = %q, want different from before marking lost (%q)", got.Version, before.Version)
		}
	})

	t.Run("fails with errEnvRecordClaimLost when the microvm id no longer matches (a concurrent reprovision already replaced it)", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
			t.Fatalf("claim for provision: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateRunning, "vm-1", "vm-1.example.com"); err != nil {
			t.Fatalf("set state running: %v", err)
		}

		err := ledger.MarkLost(ctx, name, "vm-stale-id")
		if !errors.Is(err, errEnvRecordClaimLost) {
			t.Fatalf("err = %v, want errEnvRecordClaimLost", err)
		}
		got, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after failed mark lost: %v", err)
		}
		if got.State != envStateRunning {
			t.Errorf("State = %q, want %q (unchanged, record survives a lost claim)", got.State, envStateRunning)
		}
	})

	t.Run("clears a still-pending TransitionDeadline back to 0", func(t *testing.T) {
		t.Parallel()
		ledger, name := newTestDynamoEnvLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.CreateBinding(ctx, name, testLaunchSpec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding: %v", err)
		}
		created, _, _ := ledger.Get(ctx, name)
		if err := ledger.ClaimForProvision(ctx, name, created.Version, now.Add(time.Minute).Unix(), now); err != nil {
			t.Fatalf("claim for provision: %v", err)
		}
		if err := ledger.SetState(ctx, name, envStateProvisioning, "vm-1", ""); err != nil {
			t.Fatalf("set state (record microvm id): %v", err)
		}
		claimed, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after claim: %v", err)
		}
		if claimed.TransitionDeadline == 0 {
			t.Fatal("TransitionDeadline = 0 after claim, want nonzero (test setup invariant)")
		}

		if err := ledger.MarkLost(ctx, name, "vm-1"); err != nil {
			t.Fatalf("mark lost: %v", err)
		}

		got, _, err := ledger.Get(ctx, name)
		if err != nil {
			t.Fatalf("get after mark lost: %v", err)
		}
		if got.TransitionDeadline != 0 {
			t.Errorf("TransitionDeadline = %d, want 0 (cleared by mark lost)", got.TransitionDeadline)
		}
	})
}

func TestEnsureTable(t *testing.T) {
	t.Parallel()

	t.Run("新規テーブルが作成されTTLが有効化される", func(t *testing.T) {
		t.Parallel()
		db, tableName := newTestTableDB(t)
		ctx := context.Background()

		if err := ensureTable(ctx, db, tableName); err != nil {
			t.Fatalf("ensure table: %v", err)
		}

		if _, err := db.Table(tableName).Describe().Run(ctx); err != nil {
			t.Errorf("describe table: %v", err)
		}

		ttl, err := db.Table(tableName).DescribeTTL().Run(ctx)
		if err != nil {
			t.Fatalf("describe ttl: %v", err)
		}
		if ttl.Status != dynamo.TTLEnabled && ttl.Status != dynamo.TTLEnabling {
			t.Errorf("ttl status = %v, want %v or %v", ttl.Status, dynamo.TTLEnabled, dynamo.TTLEnabling)
		}
		if ttl.Attribute != recordTableTTLAttribute {
			t.Errorf("ttl attribute = %q, want %q", ttl.Attribute, recordTableTTLAttribute)
		}
	})

	t.Run("2回目の呼び出しは冪等", func(t *testing.T) {
		t.Parallel()
		db, tableName := newTestTableDB(t)
		ctx := context.Background()

		if err := ensureTable(ctx, db, tableName); err != nil {
			t.Fatalf("ensure table (1st call): %v", err)
		}
		if err := ensureTable(ctx, db, tableName); err != nil {
			t.Fatalf("ensure table (2nd call): %v", err)
		}
	})
}

func TestVerifyTableExists(t *testing.T) {
	t.Parallel()

	t.Run("存在するテーブルはnilを返す", func(t *testing.T) {
		t.Parallel()
		db, tableName := newTestTableDB(t)
		ctx := context.Background()
		if err := ensureTable(ctx, db, tableName); err != nil {
			t.Fatalf("ensure table: %v", err)
		}

		if err := verifyTableExists(ctx, db, tableName); err != nil {
			t.Errorf("verify table exists: %v", err)
		}
	})

	t.Run("存在しないテーブルはエラーを返す", func(t *testing.T) {
		t.Parallel()
		db := newTestDynamoDB(t)
		tableName := newTestTableName(t)

		if err := verifyTableExists(context.Background(), db, tableName); err == nil {
			t.Fatal("expected error, got nil")
		}
	})
}
