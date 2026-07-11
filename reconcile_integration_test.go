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
	ledgerA := newDynamoVMLedger(db.Table(tableName))
	ledgerB := newDynamoVMLedger(db.Table(tableName))

	const imageArn = "arn:aws:lambda:us-east-1:123456789012:microvm-image:api"
	ctx := context.Background()
	now := time.Now().UTC()
	microvmIDs := []string{"vm-1", "vm-2", "vm-3"}
	for _, id := range microvmIDs {
		if err := ledgerA.Register(ctx, imageArn, id, now); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
	}

	var runCount atomic.Int64
	var mu sync.Mutex
	seen := map[string]int{}
	run := func(_ context.Context, tick probeTick) (bool, error) {
		runCount.Add(1)
		mu.Lock()
		seen[tick.MicrovmID]++
		mu.Unlock()
		return false, nil
	}

	// A long interval keeps each scheduler's own background loop from
	// firing during the test; round is invoked directly and concurrently
	// below to simulate both processes' tick landing in the same instant.
	schedA := newReconcileScheduler(ctx, ledgerA, time.Hour, run)
	defer schedA.StopAll()
	schedB := newReconcileScheduler(ctx, ledgerB, time.Hour, run)
	defer schedB.StopAll()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); schedA.round(ctx) }()
	go func() { defer wg.Done(); schedB.round(ctx) }()
	wg.Wait()

	if got := runCount.Load(); got != int64(len(microvmIDs)) {
		t.Errorf("total run calls across both schedulers = %d, want %d (the lease must let exactly one of them reconcile this round)", got, len(microvmIDs))
	}
	mu.Lock()
	defer mu.Unlock()
	for _, id := range microvmIDs {
		if seen[id] != 1 {
			t.Errorf("record %s was ticked %d times, want 1", id, seen[id])
		}
	}
}
