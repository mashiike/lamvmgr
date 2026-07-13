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

// newTestDynamoVMLedger returns a dynamoVMLedger backed by a freshly created,
// uniquely-named table on dynamodb-local (see newTestTableDB), along with an
// imageArn/microvmID pair to use with it.
func newTestDynamoVMLedger(t *testing.T) (*dynamoVMLedger, string, string) {
	t.Helper()
	db, tableName := newTestTableDB(t)
	if err := ensureTable(context.Background(), db, tableName); err != nil {
		t.Fatalf("ensure table: %v", err)
	}
	return newDynamoVMLedger(db.Table(tableName)), "arn:aws:lambda:us-east-1:123456789012:microvm-image/api", "microvm-1"
}

func TestDynamoVMLedger_RegisterGetDeleteRoundTrip(t *testing.T) {
	t.Parallel()
	ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
	ctx := context.Background()

	if _, ok, err := ledger.Get(ctx, imageArn, microvmID); err != nil {
		t.Fatalf("get before register: %v", err)
	} else if ok {
		t.Fatal("get before register: ok = true, want false")
	}

	now := time.Now().UTC().Truncate(time.Second)
	if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
		t.Fatalf("register: %v", err)
	}

	rec, ok, err := ledger.Get(ctx, imageArn, microvmID)
	if err != nil {
		t.Fatalf("get after register: %v", err)
	}
	if !ok {
		t.Fatal("get after register: ok = false, want true")
	}
	if rec.State != vmStateProvisioning {
		t.Errorf("State = %q, want %q", rec.State, vmStateProvisioning)
	}
	if !rec.CreatedAt.Equal(now) {
		t.Errorf("CreatedAt = %v, want %v", rec.CreatedAt, now)
	}
	if want := now.Add(microvmMaxLifetimeSeconds * time.Second).Unix(); rec.ExpiresAt != want {
		t.Errorf("ExpiresAt = %d, want %d", rec.ExpiresAt, want)
	}

	if err := ledger.Delete(ctx, imageArn, microvmID); err != nil {
		t.Fatalf("delete: %v", err)
	}

	if _, ok, err := ledger.Get(ctx, imageArn, microvmID); err != nil {
		t.Fatalf("get after delete: %v", err)
	} else if ok {
		t.Fatal("get after delete: ok = true, want false")
	}
}

func TestDynamoVMLedger_Delete_idempotentWhenNeverRegistered(t *testing.T) {
	t.Parallel()
	ledger, imageArn, microvmID := newTestDynamoVMLedger(t)

	if err := ledger.Delete(context.Background(), imageArn, microvmID); err != nil {
		t.Fatalf("delete: %v", err)
	}
}

func TestDynamoVMLedger_Register_conflictsOnDuplicateMicrovmID(t *testing.T) {
	t.Parallel()
	ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
	ctx := context.Background()
	now := time.Now().UTC()

	if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
		t.Fatalf("first register: %v", err)
	}
	if err := ledger.Register(ctx, imageArn, microvmID, now); err == nil {
		t.Fatal("second register: expected error, got nil")
	}
}

func TestDynamoVMLedger_SetState(t *testing.T) {
	t.Parallel()

	t.Run("transitions state and bumps the internal version", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		before, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get before set state: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "vm-1.example.com", now); err != nil {
			t.Fatalf("set state active: %v", err)
		}

		rec, ok, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if !ok {
			t.Fatal("get: ok = false, want true")
		}
		if rec.State != vmStateActive {
			t.Errorf("State = %q, want %q", rec.State, vmStateActive)
		}
		if rec.Endpoint != "vm-1.example.com" {
			t.Errorf("Endpoint = %q, want %q", rec.Endpoint, "vm-1.example.com")
		}
		if rec.Version == before.Version {
			t.Errorf("Version = %q, want different from before SetState (%q)", rec.Version, before.Version)
		}
	})

	t.Run("an empty endpoint leaves the stored endpoint unchanged", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "vm-1.example.com", now); err != nil {
			t.Fatalf("set state active: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}

		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if rec.Endpoint != "vm-1.example.com" {
			t.Errorf("Endpoint = %q, want %q (unchanged)", rec.Endpoint, "vm-1.example.com")
		}
	})

	t.Run("transitioning into idle sets LastActivity to now", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", now); err != nil {
			t.Fatalf("set state active: %v", err)
		}

		idleSince := now.Add(-90 * time.Minute)
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", idleSince); err != nil {
			t.Fatalf("set state idle: %v", err)
		}

		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if !rec.LastActivity.Equal(idleSince) {
			t.Errorf("LastActivity = %v, want %v", rec.LastActivity, idleSince)
		}
	})

	t.Run("transitioning out of idle sets LastActivity to now", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		idleSince := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, idleSince); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", idleSince); err != nil {
			t.Fatalf("set state idle: %v", err)
		}

		activatedAt := idleSince.Add(time.Hour)
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", activatedAt); err != nil {
			t.Fatalf("set state active: %v", err)
		}

		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if !rec.LastActivity.Equal(activatedAt) {
			t.Errorf("LastActivity = %v, want %v", rec.LastActivity, activatedAt)
		}
	})

	t.Run("a repeated idle transition does not reset LastActivity", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", now); err != nil {
			t.Fatalf("set state active: %v", err)
		}

		firstIdleSince := now
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", firstIdleSince); err != nil {
			t.Fatalf("first set state idle: %v", err)
		}

		laterObservation := now.Add(time.Minute)
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", laterObservation); err != nil {
			t.Fatalf("second set state idle: %v", err)
		}

		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if !rec.LastActivity.Equal(firstIdleSince) {
			t.Errorf("LastActivity = %v, want %v (preserved from the first idle transition)", rec.LastActivity, firstIdleSince)
		}
	})

	t.Run("returning to active after idle then idle again starts a fresh idle streak", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", now); err != nil {
			t.Fatalf("set state active: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", now.Add(time.Hour)); err != nil {
			t.Fatalf("set state active again: %v", err)
		}

		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if rec.State != vmStateActive {
			t.Errorf("State = %q, want %q", rec.State, vmStateActive)
		}

		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now.Add(2*time.Hour)); err != nil {
			t.Fatalf("set state idle again: %v", err)
		}
		rec, _, err = ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if !rec.LastActivity.Equal(now.Add(2 * time.Hour)) {
			t.Errorf("LastActivity = %v, want %v (a fresh idle streak, not the earlier one)", rec.LastActivity, now.Add(2*time.Hour))
		}
	})

	t.Run("is a no-op if the record was never registered, rather than recreating it", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", now); err != nil {
			t.Fatalf("set state: %v", err)
		}

		if _, ok, err := ledger.Get(ctx, imageArn, microvmID); err != nil {
			t.Fatalf("get: %v", err)
		} else if ok {
			t.Fatal("get: ok = true, want false (SetState must not recreate a missing record)")
		}
	})

	t.Run("concurrent writers racing on the same record both eventually succeed via internal retry", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		before, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get before set state: %v", err)
		}

		errs := make(chan error, 2)
		for range 2 {
			go func() {
				errs <- ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", now)
			}()
		}
		for range 2 {
			if err := <-errs; err != nil {
				t.Errorf("set state: %v", err)
			}
		}

		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if rec.Version == before.Version {
			t.Errorf("Version = %q, want different from before the two set-states (%q)", rec.Version, before.Version)
		}
	})
}

func TestDynamoVMLedger_List(t *testing.T) {
	t.Parallel()

	const imageArn = "arn:aws:lambda:us-east-1:123456789012:microvm-image/api"

	t.Run("returns every state's records for the image in a single read", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, _ := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, "vm-provisioning", now); err != nil {
			t.Fatalf("register vm-provisioning: %v", err)
		}
		if err := ledger.Register(ctx, imageArn, "vm-active", now); err != nil {
			t.Fatalf("register vm-active: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, "vm-active", vmStateActive, "", now); err != nil {
			t.Fatalf("set vm-active active: %v", err)
		}
		if err := ledger.Register(ctx, imageArn, "vm-idle", now); err != nil {
			t.Fatalf("register vm-idle: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, "vm-idle", vmStateIdle, "", now); err != nil {
			t.Fatalf("set vm-idle idle: %v", err)
		}
		if err := ledger.Register(ctx, imageArn, "vm-suspended", now); err != nil {
			t.Fatalf("register vm-suspended: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, "vm-suspended", vmStateSuspended, "", now); err != nil {
			t.Fatalf("set vm-suspended suspended: %v", err)
		}

		recs, err := ledger.List(ctx, imageArn)
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		got := make(map[string]string, len(recs))
		for _, rec := range recs {
			got[rec.microvmID()] = rec.State
		}
		want := map[string]string{
			"vm-provisioning": vmStateProvisioning,
			"vm-active":       vmStateActive,
			"vm-idle":         vmStateIdle,
			"vm-suspended":    vmStateSuspended,
		}
		if len(got) != len(want) {
			t.Fatalf("got %d records, want %d: %v", len(got), len(want), got)
		}
		for id, wantState := range want {
			if got[id] != wantState {
				t.Errorf("record %s State = %q, want %q", id, got[id], wantState)
			}
		}
	})

	t.Run("empty when the image has no vms", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, _ := newTestDynamoVMLedger(t)
		ctx := context.Background()

		recs, err := ledger.List(ctx, imageArn)
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(recs) != 0 {
			t.Errorf("len(recs) = %d, want 0", len(recs))
		}
	})

	t.Run("deleting a vm removes it from the list", func(t *testing.T) {
		t.Parallel()
		ledger, _, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.Delete(ctx, imageArn, microvmID); err != nil {
			t.Fatalf("delete: %v", err)
		}

		recs, err := ledger.List(ctx, imageArn)
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(recs) != 0 {
			t.Errorf("len(recs) = %d, want 0", len(recs))
		}
	})

	t.Run("vms under different images don't appear in each other's list", func(t *testing.T) {
		t.Parallel()
		ledger, _, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		const otherImageArn = "arn:aws:lambda:us-east-1:123456789012:microvm-image/other"
		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		recs, err := ledger.List(ctx, otherImageArn)
		if err != nil {
			t.Fatalf("list for other image: %v", err)
		}
		if len(recs) != 0 {
			t.Errorf("len(recs) for other image = %d, want 0", len(recs))
		}
	})
}

func TestDynamoVMLedger_ScanAll(t *testing.T) {
	t.Parallel()

	t.Run("returns every image's records in a single scan", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, _ := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		const otherImageArn = "arn:aws:lambda:us-east-1:123456789012:microvm-image/other"
		if err := ledger.Register(ctx, imageArn, "vm-1", now); err != nil {
			t.Fatalf("register vm-1: %v", err)
		}
		if err := ledger.Register(ctx, otherImageArn, "vm-2", now); err != nil {
			t.Fatalf("register vm-2: %v", err)
		}

		recs, err := ledger.ScanAll(ctx)
		if err != nil {
			t.Fatalf("scan all: %v", err)
		}
		got := make(map[string]string, len(recs))
		for _, rec := range recs {
			got[rec.microvmID()] = rec.imageArn()
		}
		want := map[string]string{"vm-1": imageArn, "vm-2": otherImageArn}
		if len(got) != len(want) {
			t.Fatalf("got %d records, want %d: %v", len(got), len(want), got)
		}
		for id, wantArn := range want {
			if got[id] != wantArn {
				t.Errorf("record %s imageArn = %q, want %q", id, got[id], wantArn)
			}
		}
	})

	t.Run("empty when the table has no vm records", func(t *testing.T) {
		t.Parallel()
		ledger, _, _ := newTestDynamoVMLedger(t)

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
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()

		if err := ledger.Register(ctx, imageArn, microvmID, time.Now().UTC()); err != nil {
			t.Fatalf("register: %v", err)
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

func TestDynamoVMLedger_ClaimTick(t *testing.T) {
	t.Parallel()

	t.Run("first claim on an unclaimed lease succeeds", func(t *testing.T) {
		t.Parallel()
		ledger, _, _ := newTestDynamoVMLedger(t)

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
		ledger, _, _ := newTestDynamoVMLedger(t)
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
		ledger, _, _ := newTestDynamoVMLedger(t)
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
		ledger, _, _ := newTestDynamoVMLedger(t)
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

func TestDynamoVMLedger_AcquireIdle(t *testing.T) {
	t.Parallel()

	t.Run("transitions idle to active, bumps version, and sets LastActivity to now", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "vm-1.example.com", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get before acquire: %v", err)
		}

		acquiredAt := now.Add(time.Minute)
		if err := ledger.AcquireIdle(ctx, imageArn, microvmID, rec.Version, acquiredAt); err != nil {
			t.Fatalf("acquire idle: %v", err)
		}

		got, ok, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after acquire: %v", err)
		}
		if !ok {
			t.Fatal("get after acquire: ok = false, want true")
		}
		if got.State != vmStateActive {
			t.Errorf("State = %q, want %q", got.State, vmStateActive)
		}
		if got.Version == rec.Version {
			t.Errorf("Version = %q, want different from before acquiring (%q)", got.Version, rec.Version)
		}
		if !got.LastActivity.Equal(acquiredAt) {
			t.Errorf("LastActivity = %v, want %v", got.LastActivity, acquiredAt)
		}
		if got.Endpoint != "vm-1.example.com" {
			t.Errorf("Endpoint = %q, want %q (unchanged)", got.Endpoint, "vm-1.example.com")
		}
		if !got.CreatedAt.Equal(rec.CreatedAt) {
			t.Errorf("CreatedAt = %v, want %v (unchanged)", got.CreatedAt, rec.CreatedAt)
		}
	})

	t.Run("fails with errVMRecordClaimLost when the version no longer matches", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		err = ledger.AcquireIdle(ctx, imageArn, microvmID, rec.Version+"-mismatch", now)
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})

	t.Run("fails with errVMRecordClaimLost when the record is no longer idle", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", now); err != nil {
			t.Fatalf("set state active: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		err = ledger.AcquireIdle(ctx, imageArn, microvmID, rec.Version, now)
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})

	t.Run("fails with errVMRecordClaimLost when the record doesn't exist", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)

		err := ledger.AcquireIdle(context.Background(), imageArn, microvmID, "nonexistent-version", time.Now())
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})
}

func TestDynamoVMLedger_ClaimForTermination(t *testing.T) {
	t.Parallel()

	t.Run("deletes the record when it is still idle at the expected version", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		if err := ledger.ClaimForTermination(ctx, imageArn, microvmID, vmStateIdle, rec.Version); err != nil {
			t.Fatalf("claim idle for termination: %v", err)
		}

		if _, ok, err := ledger.Get(ctx, imageArn, microvmID); err != nil {
			t.Fatalf("get after claim: %v", err)
		} else if ok {
			t.Fatal("get after claim: ok = true, want false")
		}
	})

	t.Run("fails with errVMRecordClaimLost when the version no longer matches", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		err = ledger.ClaimForTermination(ctx, imageArn, microvmID, vmStateIdle, rec.Version+"-mismatch")
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
		if _, ok, err := ledger.Get(ctx, imageArn, microvmID); err != nil {
			t.Fatalf("get after failed claim: %v", err)
		} else if !ok {
			t.Fatal("get after failed claim: ok = false, want true (record must survive a lost claim)")
		}
	})

	t.Run("fails with errVMRecordClaimLost when the record is no longer idle", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", now); err != nil {
			t.Fatalf("set state active: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		err = ledger.ClaimForTermination(ctx, imageArn, microvmID, vmStateIdle, rec.Version)
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})

	t.Run("fails with errVMRecordClaimLost when the record doesn't exist", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)

		err := ledger.ClaimForTermination(context.Background(), imageArn, microvmID, vmStateIdle, "nonexistent-version")
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})
}

// TestDynamoVMLedger_Restore covers claimAndTerminate's compensating action:
// re-creating a vmRecord that ClaimForTermination's conditional Delete
// already removed, once a subsequent TerminateMicrovm call fails.
func TestDynamoVMLedger_Restore(t *testing.T) {
	t.Parallel()

	t.Run("re-creates the record with a fresh Version, preserving the rest of its fields", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "vm-1.example.com", now); err != nil {
			t.Fatalf("set state active: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get before claim: %v", err)
		}

		if err := ledger.ClaimForTermination(ctx, imageArn, microvmID, vmStateActive, rec.Version); err != nil {
			t.Fatalf("claim for termination: %v", err)
		}
		if _, ok, err := ledger.Get(ctx, imageArn, microvmID); err != nil {
			t.Fatalf("get after claim: %v", err)
		} else if ok {
			t.Fatal("get after claim: ok = true, want false (claim already deleted it)")
		}

		if err := ledger.Restore(ctx, rec); err != nil {
			t.Fatalf("restore: %v", err)
		}

		got, ok, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after restore: %v", err)
		}
		if !ok {
			t.Fatal("get after restore: ok = false, want true")
		}
		if got.State != vmStateActive {
			t.Errorf("State = %q, want %q", got.State, vmStateActive)
		}
		if got.Endpoint != "vm-1.example.com" {
			t.Errorf("Endpoint = %q, want %q (unchanged)", got.Endpoint, "vm-1.example.com")
		}
		if !got.CreatedAt.Equal(rec.CreatedAt) {
			t.Errorf("CreatedAt = %v, want %v (unchanged)", got.CreatedAt, rec.CreatedAt)
		}
		if !got.LastActivity.Equal(rec.LastActivity) {
			t.Errorf("LastActivity = %v, want %v (unchanged)", got.LastActivity, rec.LastActivity)
		}
		if got.ExpiresAt != rec.ExpiresAt {
			t.Errorf("ExpiresAt = %d, want %d (unchanged)", got.ExpiresAt, rec.ExpiresAt)
		}
		if got.Version == rec.Version {
			t.Errorf("Version = %q, want different from before the claim deleted it (%q)", got.Version, rec.Version)
		}
	})

	t.Run("fails when a record already exists at that SK", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		if err := ledger.Restore(ctx, rec); err == nil {
			t.Fatal("expected error, got nil")
		}

		got, ok, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after failed restore: %v", err)
		}
		if !ok || got.Version != rec.Version {
			t.Errorf("existing record was overwritten by a failed restore: Version = %q, want %q (unchanged)", got.Version, rec.Version)
		}
	})
}

// TestDynamoVMLedger_AcquireIdleVsClaimForTermination_singleWinner is the
// required concurrency regression test for the
// terminate-vs-MicroVM-Selection-Tier-1-acquire invariant (see
// claimAndTerminate's doc comment): MicroVM Selection Tier 1 placement
// (AcquireIdle) and the idle-timeout terminate path
// (ClaimForTermination) racing for the same idle vmRecord must produce
// exactly one winner, never both and never neither.
func TestDynamoVMLedger_AcquireIdleVsClaimForTermination_singleWinner(t *testing.T) {
	t.Parallel()

	for trial := range 20 {
		t.Run(fmt.Sprintf("trial %d", trial), func(t *testing.T) {
			t.Parallel()
			ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
			ctx := context.Background()
			now := time.Now().UTC()

			if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
				t.Fatalf("register: %v", err)
			}
			if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "vm-1.example.com", now); err != nil {
				t.Fatalf("set state idle: %v", err)
			}
			rec, _, err := ledger.Get(ctx, imageArn, microvmID)
			if err != nil {
				t.Fatalf("get: %v", err)
			}

			var wg sync.WaitGroup
			var acquireErr, claimErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				acquireErr = ledger.AcquireIdle(ctx, imageArn, microvmID, rec.Version, now)
			}()
			go func() {
				defer wg.Done()
				claimErr = ledger.ClaimForTermination(ctx, imageArn, microvmID, vmStateIdle, rec.Version)
			}()
			wg.Wait()

			acquireWon := acquireErr == nil
			claimWon := claimErr == nil
			if acquireWon == claimWon {
				t.Fatalf("acquireErr = %v, claimErr = %v: want exactly one nil", acquireErr, claimErr)
			}
			if !acquireWon && !errors.Is(acquireErr, errVMRecordClaimLost) {
				t.Errorf("acquireErr = %v, want errVMRecordClaimLost", acquireErr)
			}
			if !claimWon && !errors.Is(claimErr, errVMRecordClaimLost) {
				t.Errorf("claimErr = %v, want errVMRecordClaimLost", claimErr)
			}

			got, ok, err := ledger.Get(ctx, imageArn, microvmID)
			if err != nil {
				t.Fatalf("get after race: %v", err)
			}
			switch {
			case acquireWon && !ok:
				t.Error("AcquireIdle won but the record is gone")
			case acquireWon && got.State != vmStateActive:
				t.Errorf("AcquireIdle won but State = %q, want %q", got.State, vmStateActive)
			case claimWon && ok:
				t.Error("ClaimForTermination won but the record still exists")
			}
		})
	}
}

func TestDynamoVMLedger_ClaimIdleForSuspend(t *testing.T) {
	t.Parallel()

	t.Run("transitions idle to suspended and bumps version", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "vm-1.example.com", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get before claim: %v", err)
		}

		shortExpiresAt := now.Add(time.Hour).Unix()
		if err := ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, rec.Version, shortExpiresAt); err != nil {
			t.Fatalf("claim idle for suspend: %v", err)
		}

		got, ok, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after claim: %v", err)
		}
		if !ok {
			t.Fatal("get after claim: ok = false, want true")
		}
		if got.State != vmStateSuspended {
			t.Errorf("State = %q, want %q", got.State, vmStateSuspended)
		}
		if got.Version == rec.Version {
			t.Errorf("Version = %q, want different from before claiming (%q)", got.Version, rec.Version)
		}
		if got.Endpoint != "vm-1.example.com" {
			t.Errorf("Endpoint = %q, want %q (unchanged)", got.Endpoint, "vm-1.example.com")
		}
	})

	t.Run("fails with errVMRecordClaimLost when the version no longer matches", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		err = ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, rec.Version+"-mismatch", now.Add(time.Hour).Unix())
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
		got, ok, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after failed claim: %v", err)
		}
		if !ok || got.State != vmStateIdle {
			t.Errorf("State = %q, want %q (unchanged, record survives a lost claim)", got.State, vmStateIdle)
		}
	})

	t.Run("fails with errVMRecordClaimLost when the record is no longer idle", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", now); err != nil {
			t.Fatalf("set state active: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		err = ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, rec.Version, now.Add(time.Hour).Unix())
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})

	t.Run("fails with errVMRecordClaimLost when the record doesn't exist", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)

		err := ledger.ClaimIdleForSuspend(context.Background(), imageArn, microvmID, "nonexistent-version", time.Now().Add(time.Hour).Unix())
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})

	t.Run("shortens ExpiresAt to the suspend window instead of leaving the 8h registration TTL", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		registered, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get before claim: %v", err)
		}

		shortExpiresAt := now.Add(45 * time.Minute).Unix()
		if err := ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, rec.Version, shortExpiresAt); err != nil {
			t.Fatalf("claim idle for suspend: %v", err)
		}

		got, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after claim: %v", err)
		}
		if got.ExpiresAt != shortExpiresAt {
			t.Errorf("ExpiresAt = %d, want %d (shortened to the suspend window)", got.ExpiresAt, shortExpiresAt)
		}
		if got.ExpiresAt == registered.ExpiresAt {
			t.Errorf("ExpiresAt = %d, want different from the original 8h registration TTL (%d)", got.ExpiresAt, registered.ExpiresAt)
		}
	})

	t.Run("AcquireSuspended restores ExpiresAt to CreatedAt+8h after the suspend window shortened it", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		registered, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get before claim: %v", err)
		}

		if err := ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, rec.Version, now.Add(45*time.Minute).Unix()); err != nil {
			t.Fatalf("claim idle for suspend: %v", err)
		}
		suspended, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after suspend: %v", err)
		}

		resumedAt := now.Add(time.Hour)
		restoredExpiresAt := registered.CreatedAt.Add(microvmMaxLifetimeSeconds * time.Second).Unix()
		if err := ledger.AcquireSuspended(ctx, imageArn, microvmID, suspended.Version, restoredExpiresAt, resumedAt); err != nil {
			t.Fatalf("acquire suspended: %v", err)
		}

		got, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after acquire: %v", err)
		}
		if got.ExpiresAt != registered.ExpiresAt {
			t.Errorf("ExpiresAt = %d, want %d (restored to CreatedAt+8h, matching Register's own TTL)", got.ExpiresAt, registered.ExpiresAt)
		}
	})
}

func TestDynamoVMLedger_AcquireSuspended(t *testing.T) {
	t.Parallel()

	t.Run("transitions suspended to active, bumps version, and sets LastActivity to now", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC().Truncate(time.Second)

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "vm-1.example.com", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if err := ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, rec.Version, now.Add(time.Hour).Unix()); err != nil {
			t.Fatalf("claim idle for suspend: %v", err)
		}
		suspended, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after suspend: %v", err)
		}

		resumedAt := now.Add(time.Hour)
		restoredExpiresAt := now.Add(microvmMaxLifetimeSeconds * time.Second).Unix()
		if err := ledger.AcquireSuspended(ctx, imageArn, microvmID, suspended.Version, restoredExpiresAt, resumedAt); err != nil {
			t.Fatalf("acquire suspended: %v", err)
		}

		got, ok, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after acquire: %v", err)
		}
		if !ok {
			t.Fatal("get after acquire: ok = false, want true")
		}
		if got.State != vmStateActive {
			t.Errorf("State = %q, want %q", got.State, vmStateActive)
		}
		if got.Version == suspended.Version {
			t.Errorf("Version = %q, want different from before acquiring (%q)", got.Version, suspended.Version)
		}
		if !got.LastActivity.Equal(resumedAt) {
			t.Errorf("LastActivity = %v, want %v", got.LastActivity, resumedAt)
		}
		if got.Endpoint != "vm-1.example.com" {
			t.Errorf("Endpoint = %q, want %q (unchanged)", got.Endpoint, "vm-1.example.com")
		}
		if got.ExpiresAt != restoredExpiresAt {
			t.Errorf("ExpiresAt = %d, want %d (restored to the full lifetime)", got.ExpiresAt, restoredExpiresAt)
		}
	})

	t.Run("fails with errVMRecordClaimLost when the version no longer matches", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}
		if err := ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, rec.Version, now.Add(time.Hour).Unix()); err != nil {
			t.Fatalf("claim idle for suspend: %v", err)
		}
		suspended, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after suspend: %v", err)
		}

		err = ledger.AcquireSuspended(ctx, imageArn, microvmID, suspended.Version+"-mismatch", now.Add(microvmMaxLifetimeSeconds*time.Second).Unix(), now)
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})

	t.Run("fails with errVMRecordClaimLost when the record is not suspended", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()
		now := time.Now().UTC()

		if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "", now); err != nil {
			t.Fatalf("set state idle: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get: %v", err)
		}

		err = ledger.AcquireSuspended(ctx, imageArn, microvmID, rec.Version, now.Add(microvmMaxLifetimeSeconds*time.Second).Unix(), now)
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})

	t.Run("fails with errVMRecordClaimLost when the record doesn't exist", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)

		now := time.Now()
		err := ledger.AcquireSuspended(context.Background(), imageArn, microvmID, "nonexistent-version", now.Add(microvmMaxLifetimeSeconds*time.Second).Unix(), now)
		if !errors.Is(err, errVMRecordClaimLost) {
			t.Fatalf("err = %v, want errVMRecordClaimLost", err)
		}
	})
}

func TestDynamoVMLedger_TransitionState(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2024, 1, 1, 12, 0, 0, 0, time.UTC)

	t.Run("active から idle への遷移で LastActivity が now になる", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()

		if err := ledger.Register(ctx, imageArn, microvmID, baseTime); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", baseTime); err != nil {
			t.Fatalf("set state active: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get before transition: %v", err)
		}

		t1 := baseTime.Add(time.Hour)
		if err := ledger.TransitionState(ctx, imageArn, microvmID, vmStateActive, vmStateIdle, rec.Version, t1); err != nil {
			t.Fatalf("transition active to idle: %v", err)
		}

		got, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after transition: %v", err)
		}
		if !got.LastActivity.Equal(t1) {
			t.Errorf("LastActivity = %v, want %v", got.LastActivity, t1)
		}
	})

	t.Run("idle から idle への継続では LastActivity が保持される", func(t *testing.T) {
		t.Parallel()
		ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
		ctx := context.Background()

		if err := ledger.Register(ctx, imageArn, microvmID, baseTime); err != nil {
			t.Fatalf("register: %v", err)
		}
		if err := ledger.SetState(ctx, imageArn, microvmID, vmStateActive, "", baseTime); err != nil {
			t.Fatalf("set state active: %v", err)
		}
		rec, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get before first transition: %v", err)
		}

		t1 := baseTime.Add(time.Hour)
		if err := ledger.TransitionState(ctx, imageArn, microvmID, vmStateActive, vmStateIdle, rec.Version, t1); err != nil {
			t.Fatalf("transition active to idle: %v", err)
		}
		idle, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after first transition: %v", err)
		}

		t2 := baseTime.Add(2 * time.Hour)
		if err := ledger.TransitionState(ctx, imageArn, microvmID, vmStateIdle, vmStateIdle, idle.Version, t2); err != nil {
			t.Fatalf("transition idle to idle: %v", err)
		}

		got, _, err := ledger.Get(ctx, imageArn, microvmID)
		if err != nil {
			t.Fatalf("get after second transition: %v", err)
		}
		if !got.LastActivity.Equal(t1) {
			t.Errorf("LastActivity = %v, want %v (preserved from the first idle transition, not %v)", got.LastActivity, t1, t2)
		}
	})
}

// TestDynamoVMLedger_AcquireIdleVsClaimIdleForSuspend_singleWinner is the T6
// analog of TestDynamoVMLedger_AcquireIdleVsClaimForTermination_singleWinner:
// MicroVM Selection Tier 1 placement (AcquireIdle) and the idle-timeout
// suspend path (ClaimIdleForSuspend) racing for the same idle vmRecord must
// produce exactly one winner, never both and never neither.
func TestDynamoVMLedger_AcquireIdleVsClaimIdleForSuspend_singleWinner(t *testing.T) {
	t.Parallel()

	for trial := range 20 {
		t.Run(fmt.Sprintf("trial %d", trial), func(t *testing.T) {
			t.Parallel()
			ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
			ctx := context.Background()
			now := time.Now().UTC()

			if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
				t.Fatalf("register: %v", err)
			}
			if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "vm-1.example.com", now); err != nil {
				t.Fatalf("set state idle: %v", err)
			}
			rec, _, err := ledger.Get(ctx, imageArn, microvmID)
			if err != nil {
				t.Fatalf("get: %v", err)
			}

			var wg sync.WaitGroup
			var acquireErr, claimErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				acquireErr = ledger.AcquireIdle(ctx, imageArn, microvmID, rec.Version, now)
			}()
			go func() {
				defer wg.Done()
				claimErr = ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, rec.Version, now.Add(time.Hour).Unix())
			}()
			wg.Wait()

			acquireWon := acquireErr == nil
			claimWon := claimErr == nil
			if acquireWon == claimWon {
				t.Fatalf("acquireErr = %v, claimErr = %v: want exactly one nil", acquireErr, claimErr)
			}
			if !acquireWon && !errors.Is(acquireErr, errVMRecordClaimLost) {
				t.Errorf("acquireErr = %v, want errVMRecordClaimLost", acquireErr)
			}
			if !claimWon && !errors.Is(claimErr, errVMRecordClaimLost) {
				t.Errorf("claimErr = %v, want errVMRecordClaimLost", claimErr)
			}

			got, ok, err := ledger.Get(ctx, imageArn, microvmID)
			if err != nil {
				t.Fatalf("get after race: %v", err)
			}
			if !ok {
				t.Fatal("get after race: record should still exist either way")
			}
			switch {
			case acquireWon && got.State != vmStateActive:
				t.Errorf("AcquireIdle won but State = %q, want %q", got.State, vmStateActive)
			case claimWon && got.State != vmStateSuspended:
				t.Errorf("ClaimIdleForSuspend won but State = %q, want %q", got.State, vmStateSuspended)
			}
		})
	}
}

// TestDynamoVMLedger_AcquireIdleVsTransitionState_singleWinner is A1's
// regression test: a probe tick's version-conditioned idle observation
// (TransitionState) and MicroVM Selection Tier 1 placement (AcquireIdle)
// racing for the same idle vmRecord must produce exactly one winner. If
// AcquireIdle wins, the tick's transition must be rejected rather than
// pushed through, so the record's final state stays vmStateActive — never
// clobbered back to idle by a tick that observed a now-stale version.
func TestDynamoVMLedger_AcquireIdleVsTransitionState_singleWinner(t *testing.T) {
	t.Parallel()

	for trial := range 20 {
		t.Run(fmt.Sprintf("trial %d", trial), func(t *testing.T) {
			t.Parallel()
			ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
			ctx := context.Background()
			now := time.Now().UTC()

			if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
				t.Fatalf("register: %v", err)
			}
			if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "vm-1.example.com", now); err != nil {
				t.Fatalf("set state idle: %v", err)
			}
			rec, _, err := ledger.Get(ctx, imageArn, microvmID)
			if err != nil {
				t.Fatalf("get: %v", err)
			}

			var wg sync.WaitGroup
			var acquireErr, tickErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				acquireErr = ledger.AcquireIdle(ctx, imageArn, microvmID, rec.Version, now)
			}()
			go func() {
				defer wg.Done()
				tickErr = ledger.TransitionState(ctx, imageArn, microvmID, vmStateIdle, vmStateIdle, rec.Version, now)
			}()
			wg.Wait()

			acquireWon := acquireErr == nil
			tickWon := tickErr == nil
			if acquireWon == tickWon {
				t.Fatalf("acquireErr = %v, tickErr = %v: want exactly one nil", acquireErr, tickErr)
			}
			if !acquireWon && !errors.Is(acquireErr, errVMRecordClaimLost) {
				t.Errorf("acquireErr = %v, want errVMRecordClaimLost", acquireErr)
			}
			if !tickWon && !errors.Is(tickErr, errVMRecordClaimLost) {
				t.Errorf("tickErr = %v, want errVMRecordClaimLost", tickErr)
			}

			got, ok, err := ledger.Get(ctx, imageArn, microvmID)
			if err != nil {
				t.Fatalf("get after race: %v", err)
			}
			if !ok {
				t.Fatal("get after race: record should still exist either way")
			}
			switch {
			case acquireWon && got.State != vmStateActive:
				t.Errorf("AcquireIdle won but State = %q, want %q", got.State, vmStateActive)
			case tickWon && got.State != vmStateIdle:
				t.Errorf("tick's idle transition won but State = %q, want %q", got.State, vmStateIdle)
			}
		})
	}
}

// TestDynamoVMLedger_AcquireSuspendedVsAcquireSuspended_singleWinner covers
// MicroVM Selection Tier 2 placement's own self-race, previously untested:
// two concurrent AcquireSuspended calls for the same suspended vmRecord must
// produce exactly one winner, never both and never neither.
func TestDynamoVMLedger_AcquireSuspendedVsAcquireSuspended_singleWinner(t *testing.T) {
	t.Parallel()

	for trial := range 20 {
		t.Run(fmt.Sprintf("trial %d", trial), func(t *testing.T) {
			t.Parallel()
			ledger, imageArn, microvmID := newTestDynamoVMLedger(t)
			ctx := context.Background()
			now := time.Now().UTC()

			if err := ledger.Register(ctx, imageArn, microvmID, now); err != nil {
				t.Fatalf("register: %v", err)
			}
			if err := ledger.SetState(ctx, imageArn, microvmID, vmStateIdle, "vm-1.example.com", now); err != nil {
				t.Fatalf("set state idle: %v", err)
			}
			rec, _, err := ledger.Get(ctx, imageArn, microvmID)
			if err != nil {
				t.Fatalf("get: %v", err)
			}
			if err := ledger.ClaimIdleForSuspend(ctx, imageArn, microvmID, rec.Version, now.Add(time.Hour).Unix()); err != nil {
				t.Fatalf("claim idle for suspend: %v", err)
			}
			suspended, _, err := ledger.Get(ctx, imageArn, microvmID)
			if err != nil {
				t.Fatalf("get after suspend: %v", err)
			}

			expiresAt := now.Add(microvmMaxLifetimeSeconds * time.Second).Unix()
			var wg sync.WaitGroup
			var firstErr, secondErr error
			wg.Add(2)
			go func() {
				defer wg.Done()
				firstErr = ledger.AcquireSuspended(ctx, imageArn, microvmID, suspended.Version, expiresAt, now)
			}()
			go func() {
				defer wg.Done()
				secondErr = ledger.AcquireSuspended(ctx, imageArn, microvmID, suspended.Version, expiresAt, now)
			}()
			wg.Wait()

			firstWon := firstErr == nil
			secondWon := secondErr == nil
			if firstWon == secondWon {
				t.Fatalf("firstErr = %v, secondErr = %v: want exactly one nil", firstErr, secondErr)
			}
			if !firstWon && !errors.Is(firstErr, errVMRecordClaimLost) {
				t.Errorf("firstErr = %v, want errVMRecordClaimLost", firstErr)
			}
			if !secondWon && !errors.Is(secondErr, errVMRecordClaimLost) {
				t.Errorf("secondErr = %v, want errVMRecordClaimLost", secondErr)
			}

			got, ok, err := ledger.Get(ctx, imageArn, microvmID)
			if err != nil {
				t.Fatalf("get after race: %v", err)
			}
			if !ok {
				t.Fatal("get after race: record should still exist")
			}
			if got.State != vmStateActive {
				t.Errorf("State = %q, want %q", got.State, vmStateActive)
			}
		})
	}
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
