package lamvmgr

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestReconcileScheduler_multiProcess_dedup is the load-bearing test for the
// TICK#ALL lease's entire reason to exist: two reconcileScheduler instances
// (standing in for two Fargate tasks/local processes) sharing one
// dynamodb-local table must not both reconcile the same round. Without the
// lease, both would win and every record would be double-ticked.
func TestReconcileScheduler_multiProcess_dedup(t *testing.T) {
	t.Parallel()

	db, tableName := newTestTableDB(t)
	if err := ensureTable(context.Background(), db, tableName); err != nil {
		t.Fatalf("ensure table: %v", err)
	}
	ledgerA := newDynamoEnvLedger(db.Table(tableName))
	ledgerB := newDynamoEnvLedger(db.Table(tableName))

	const imageArn = "arn:aws:lambda:us-east-1:123456789012:microvm-image:api"
	ctx := context.Background()
	now := time.Now().UTC()
	spec := launchSpec{ImageArn: imageArn}
	names := []string{"vm-1", "vm-2", "vm-3"}
	for _, name := range names {
		if err := ledgerA.CreateBinding(ctx, name, spec, OnVMLossGone, now); err != nil {
			t.Fatalf("create binding %s: %v", name, err)
		}
	}

	var runCount atomic.Int64
	var mu sync.Mutex
	seen := map[string]int{}
	run := func(_ context.Context, tick probeTick) (bool, error) {
		runCount.Add(1)
		mu.Lock()
		seen[tick.Name]++
		mu.Unlock()
		return false, nil
	}

	schedA := &reconcileScheduler{ledger: ledgerA, interval: time.Hour, run: run, ownerID: "owner-a"}
	schedB := &reconcileScheduler{ledger: ledgerB, interval: time.Hour, run: run, ownerID: "owner-b"}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); schedA.round(ctx) }()
	go func() { defer wg.Done(); schedB.round(ctx) }()
	wg.Wait()

	if got := runCount.Load(); got != int64(len(names)) {
		t.Errorf("total run calls across both schedulers = %d, want %d (the lease must let exactly one of them reconcile this round)", got, len(names))
	}
	mu.Lock()
	defer mu.Unlock()
	for _, name := range names {
		if seen[name] != 1 {
			t.Errorf("record %s was ticked %d times, want 1", name, seen[name])
		}
	}
}
