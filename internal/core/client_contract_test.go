package node

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/entity"
	"github.com/Vovadinamik8913/raft/internal/kv"
	"github.com/Vovadinamik8913/raft/internal/lock"
)

func elect(t *testing.T, n *RaftNode) {
	t.Helper()
	n.State.Mu.Lock()
	defer n.State.Mu.Unlock()
	n.State.CurrentTerm++
	n.becomeLeader()
}

func TestLeaseFailoverBarrier(t *testing.T) {
	old, _ := NewRaftNode("one", nil)
	now := time.Now()
	old.leaseNow = func() time.Time { return now }
	elect(t, old)
	if r, index, err := old.Lease(context.Background(), "job", "alice", 60, false); err != nil || r.Outcome != kv.OutcomeOK || index != 2 {
		t.Fatal(r, index, err)
	}
	next, _ := NewRaftNode("two", nil)
	// Локальные часы нового лидера далеко впереди; прежняя аренда всё равно защищена.
	next.leaseNow = func() time.Time { return now.Add(24 * time.Hour) }
	if _, err := next.AppendEntries(dto.AppendEntriesRequest{Term: 1, LeaderID: "one", Entries: old.State.Log, LeaderCommit: 2}); err != nil {
		t.Fatal(err)
	}
	next.Peers = []string{"http://localhost:8001"}
	elect(t, next)
	if _, _, err := next.Lease(context.Background(), "job", "bob", 60, false); !errors.Is(err, ErrNotReady) {
		t.Fatal(err)
	}
	next.State.Mu.Lock()
	next.State.MatchIndex[next.Peers[0]] = len(next.State.Log)
	next.advanceCommit()
	next.State.Mu.Unlock()
	// Убираем транспорт из моделирования: дальнейшие команды фиксируются одним узлом.
	next.Peers = nil
	if r, _, err := next.Lease(context.Background(), "job", "bob", 60, false); err != nil || r.Outcome != lock.Held {
		t.Fatal(r, err)
	}
	next.leaseNow = func() time.Time { return now.Add(24*time.Hour + 61*time.Second) }
	if r, _, err := next.Lease(context.Background(), "job", "bob", 60, false); err != nil || r.Outcome != kv.OutcomeOK {
		t.Fatal(r, err)
	}
	if r, _, err := next.Lease(context.Background(), "job", "alice", 60, false); err != nil || r.Outcome != lock.Retired {
		t.Fatal(r, err)
	}
	// Повторное применение на реплике не зависит от её собственных часов.
	follower, _ := NewRaftNode("three", nil)
	follower.leaseNow = func() time.Time { return now.Add(-24 * time.Hour) }
	_, err := follower.AppendEntries(dto.AppendEntriesRequest{Term: 2, LeaderID: "two", Entries: next.State.Log, LeaderCommit: next.State.CommitIndex})
	if err != nil {
		t.Fatal(err)
	}
	elect(t, follower)
	if r, _, err := follower.Lease(context.Background(), "job", "alice", 60, false); err != nil || r.Outcome != lock.Retired {
		t.Fatal(r, err)
	}
}

func TestTimeoutDoesNotCancelLogEntry(t *testing.T) {
	n, _ := NewRaftNode("one", []string{"http://localhost:8002"})
	n.State.State = entity.Leader
	n.State.CurrentTerm = 1
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	index, err := n.Put(ctx, dto.HashtablePostInput{Key: "x", Value: json.RawMessage("null")})
	if !errors.Is(err, context.Canceled) || index != 1 {
		t.Fatal(index, err)
	}
	if _, ok := n.Get("x"); ok {
		t.Fatal("uncommitted value visible")
	}
	n.State.Mu.Lock()
	n.State.MatchIndex = map[string]int{n.Peers[0]: 1}
	n.advanceCommit()
	n.State.Mu.Unlock()
	if item, ok := n.Get("x"); !ok || string(item.Value) != "null" {
		t.Fatal(item, ok)
	}
}

func TestLeaderURLTrustAndReset(t *testing.T) {
	n, _ := NewRaftNode("two", []string{"http://localhost:8001"}, "http://localhost:8002")
	req := dto.AppendEntriesRequest{Term: 1, LeaderID: "one", LeaderURL: "http://untrusted:9000"}
	n.AppendEntries(req)
	if _, url := n.ClientRoute(); url != "" {
		t.Fatal(url)
	}
	req.LeaderURL = "http://localhost:8001"
	n.AppendEntries(req)
	if _, url := n.ClientRoute(); url != req.LeaderURL {
		t.Fatal(url)
	}
	n.RequestVote(dto.RequestVoteRequest{Term: 2, CandidateID: "three"})
	if _, url := n.ClientRoute(); url != "" {
		t.Fatal(url)
	}
	for _, raw := range []string{"localhost:8001", "http://localhost", "http://u:p@localhost:80", "http://localhost:80/path", "http://localhost:80?x=1"} {
		if _, err := NormalizeURL(raw); err == nil {
			t.Fatal(raw)
		}
	}
}
