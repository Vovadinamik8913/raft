package node

import (
	"context"
	"strconv"
	"sync"
	"testing"

	"github.com/Vovadinamik8913/raft/internal/lock"
)

func TestLockLifecycle(t *testing.T) {
	n := singleLeader(t, "one")
	ctx := context.Background()
	if res, err := n.CASInput(ctx, lock.AcquireInput("job", "alice", 60000)); err != nil || !res.Swapped {
		t.Fatal(res, err)
	}
	if res, err := n.CASInput(ctx, lock.AcquireInput("job", "bob", 60000)); err != nil || res.Swapped || string(res.Current) != `"alice"` {
		t.Fatal(res, err)
	}
	if value, expiresAt, ok := n.ReadKey(lock.Key("job")); !ok || string(value) != `"alice"` || expiresAt == 0 {
		t.Fatal(value, expiresAt, ok)
	}
	if res, err := n.CASInput(ctx, lock.RenewInput("job", "bob", 60000)); err != nil || res.Swapped {
		t.Fatal(res, err)
	}
	if res, err := n.CASInput(ctx, lock.RenewInput("job", "alice", 60000)); err != nil || !res.Swapped {
		t.Fatal(res, err)
	}
	if res, err := n.CASInput(ctx, lock.ReleaseInput("job", "bob")); err != nil || res.Swapped {
		t.Fatal(res, err)
	}
	if res, err := n.CASInput(ctx, lock.ReleaseInput("job", "alice")); err != nil || !res.Swapped {
		t.Fatal(res, err)
	}
	if _, _, ok := n.ReadKey(lock.Key("job")); ok {
		t.Fatal("released lock still present")
	}
}

func TestExpiredLockIsAcquirable(t *testing.T) {
	n := singleLeader(t, "one")
	n.now = func() int64 { return 1000 }
	n.store.Now = func() int64 { return 1000 }
	if res, err := n.CASInput(context.Background(), lock.AcquireInput("job", "alice", 100)); err != nil || !res.Swapped {
		t.Fatal(res, err)
	}
	n.now = func() int64 { return 2000 } // срок истёк
	n.store.Now = func() int64 { return 2000 }
	if res, err := n.CASInput(context.Background(), lock.AcquireInput("job", "bob", 100)); err != nil || !res.Swapped {
		t.Fatal(res, err)
	}
	if res, err := n.CASInput(context.Background(), lock.RenewInput("job", "alice", 100)); err != nil || res.Swapped {
		t.Fatal(res, err) // аренда протухшей блокировки не возобновляется
	}
	n.now = func() int64 { return 2001 }
	n.store.Now = func() int64 { return 2001 }
	if value, _, ok := n.ReadKey(lock.Key("job")); !ok || string(value) != `"bob"` {
		t.Fatal(value, ok)
	}
}

func TestConcurrentAcquireWinsExactlyOne(t *testing.T) {
	n := singleLeader(t, "one")
	const workers = 8
	outcomes := make(chan bool, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := n.CASInput(context.Background(), lock.AcquireInput("job", "w"+strconv.Itoa(i), 60000))
			outcomes <- err == nil && res.Swapped
		}()
	}
	wg.Wait()
	close(outcomes)
	wins := 0
	for won := range outcomes {
		if won {
			wins++
		}
	}
	if wins != 1 {
		t.Fatalf("acquire winners = %d, want 1", wins)
	}
}
