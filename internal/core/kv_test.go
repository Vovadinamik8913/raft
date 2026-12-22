package node

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/entity"
)

func TestNoOpCommitsPreviousTerm(t *testing.T) {
	n, _ := NewRaftNode("one", nil)
	n.State.Log = []entity.LogEntry{{Term: 1, Command: json.RawMessage(`{"type":"hashtable_post","key":"x","value":42}`)}}
	n.State.CurrentTerm = 2
	n.becomeLeader()
	item, ok := n.Get("x")
	if !ok || string(item.Value) != "42" || n.State.CommitIndex != 2 || len(n.KVLog()) != 1 {
		t.Fatal(item, ok, n.State.CommitIndex)
	}
}

func TestWriteWithoutQuorumDoesNotApply(t *testing.T) {
	n, _ := NewRaftNode("one", []string{"http://localhost:8002", "http://localhost:8003"})
	n.State.CurrentTerm = 1
	n.becomeLeader()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	err := n.Put(ctx, dto.HashtablePostInput{Key: "x", Value: json.RawMessage(`1`)}, 0)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if _, ok := n.Get("x"); ok {
		t.Fatal("uncommitted value applied")
	}
	if len(n.KVLog()) != 1 {
		t.Fatal(n.KVLog())
	}
}

func TestFollowerCommitNeverMovesBackwards(t *testing.T) {
	n, _ := NewRaftNode("two", nil)
	entries := []entity.LogEntry{{Term: 1, Command: json.RawMessage(`{"type":"noop"}`)}, {Term: 1, Command: json.RawMessage(`{"type":"noop"}`)}}
	n.AppendEntries(dto.AppendEntriesRequest{Term: 1, LeaderID: "one", Entries: entries, LeaderCommit: 2})
	n.AppendEntries(dto.AppendEntriesRequest{Term: 1, LeaderID: "one", LeaderCommit: 2})
	if n.State.CommitIndex != 2 {
		t.Fatalf("commit moved back to %d", n.State.CommitIndex)
	}
}

func TestPendingWriteDoesNotAcknowledgeReplacement(t *testing.T) {
	n, _ := NewRaftNode("one", []string{"http://localhost:8002", "http://localhost:8003"})
	n.State.CurrentTerm = 1
	n.becomeLeader()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- n.Put(ctx, dto.HashtablePostInput{Key: "x", Value: json.RawMessage(`1`)}, 0) }()
	select {
	case <-n.wake:
	case <-ctx.Done():
		t.Fatal("write did not start")
	}
	replacement := []entity.LogEntry{{Term: 2, Command: json.RawMessage(`{"type":"noop"}`)}, {Term: 2, Command: json.RawMessage(`{"type":"hashtable_post","key":"x","value":2}`)}}
	resp, err := n.AppendEntries(dto.AppendEntriesRequest{Term: 2, LeaderID: "two", Entries: replacement, LeaderCommit: 2})
	if err != nil || !resp.Success {
		t.Fatal(resp, err)
	}
	if err := <-done; !errors.Is(err, ErrLeadershipLost) {
		t.Fatalf("replaced write acknowledged: %v", err)
	}
}
