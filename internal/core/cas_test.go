package node

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func singleLeader(t *testing.T, id string) *RaftNode {
	t.Helper()
	n, err := NewRaftNode(id, nil)
	if err != nil {
		t.Fatal(err)
	}
	n.State.CurrentTerm = 1
	n.becomeLeader()
	return n
}

func TestCASCommitReturnsResult(t *testing.T) {
	n := singleLeader(t, "one")
	res, err := n.CAS(context.Background(), "x", json.RawMessage("null"), json.RawMessage(`42`), 0)
	if err != nil || !res.Swapped || res.Current != nil {
		t.Fatal(res, err)
	}
	if item, ok := n.Get("x"); !ok || string(item.Value) != "42" {
		t.Fatal(item, ok)
	}
	res, err = n.CAS(context.Background(), "x", json.RawMessage(`7`), json.RawMessage(`1`), 0)
	if err != nil || res.Swapped || string(res.Current) != "42" {
		t.Fatal(res, err)
	}
	res, err = n.CAS(context.Background(), "x", json.RawMessage(`42`), json.RawMessage("null"), 0)
	if err != nil || !res.Swapped {
		t.Fatal(res, err)
	}
	if _, ok := n.Get("x"); ok {
		t.Fatal("key not deleted")
	}
}

func TestCASWithTTLSetsExpiry(t *testing.T) {
	n := singleLeader(t, "one")
	n.now = func() int64 { return 1000 }
	n.store.Now = func() int64 { return 1000 }
	if res, err := n.CAS(context.Background(), "x", json.RawMessage("null"), json.RawMessage(`1`), 500); err != nil || !res.Swapped {
		t.Fatal(res, err)
	}
	if _, expiresAt, ok := n.ReadKey("x"); !ok || expiresAt != 1500 {
		t.Fatal(expiresAt, ok)
	}
}

func TestCASFollowerAndQuorumErrors(t *testing.T) {
	n, _ := NewRaftNode("two", nil)
	_, err := n.CAS(context.Background(), "x", json.RawMessage("null"), json.RawMessage(`1`), 0)
	if !errors.Is(err, ErrNotLeader) {
		t.Fatal(err)
	}
	leader, _ := NewRaftNode("one", []string{"http://localhost:8002", "http://localhost:8003"})
	leader.State.CurrentTerm = 1
	leader.becomeLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	_, err = leader.CAS(ctx, "x", json.RawMessage("null"), json.RawMessage(`1`), 0)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if _, ok := leader.Get("x"); ok {
		t.Fatal("uncommitted cas applied")
	}
	if len(leader.casWaiters) != 0 || len(leader.casResults) != 0 {
		t.Fatal("cas state leaked", leader.casWaiters, leader.casResults)
	}
}
