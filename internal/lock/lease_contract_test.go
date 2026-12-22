package lock

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/Vovadinamik8913/raft/internal/kv"
)

func TestLeaseVersionsAndRetirement(t *testing.T) {
	var s Store
	now := time.Now()
	apply := func(c Command) string {
		raw, _ := json.Marshal(c)
		return s.Apply(raw, now).Outcome
	}
	prepare := func(id, owner, op string) Command {
		return s.Prepare(Command{Type: CommandType, ID: id, Op: op, Key: "k", OwnerID: owner, TTL: time.Second}, now)
	}
	if got := apply(prepare("1", "alice", "acquire")); got != kv.OutcomeOK {
		t.Fatal(got)
	}
	staleRelease := prepare("2", "alice", "release")
	staleExpiry := s.Prepare(Command{Type: CommandType, ID: "stale", Op: "acquire", Key: "k", OwnerID: "bob", TTL: time.Second}, now.Add(2*time.Second))
	if got := apply(prepare("3", "alice", "acquire")); got != kv.OutcomeOK {
		t.Fatal(got)
	}
	if got := apply(staleRelease); got != Changed {
		t.Fatal(got)
	}
	if got := apply(staleExpiry); got != Held {
		t.Fatal(got)
	}
	now = now.Add(2 * time.Second)
	if got := apply(prepare("4", "bob", "acquire")); got != kv.OutcomeOK {
		t.Fatal(got)
	}
	if got := apply(prepare("5", "alice", "acquire")); got != Retired {
		t.Fatal(got)
	}
	if got := apply(prepare("6", "bob", "release")); got != kv.OutcomeOK {
		t.Fatal(got)
	}
	if got := apply(prepare("7", "bob", "acquire")); got != Retired {
		t.Fatal(got)
	}
}

func TestLeaseRebaseProtectsExistingOwner(t *testing.T) {
	var s Store
	now := time.Now()
	grant := Command{Type: CommandType, ID: "1", Op: "acquire", Key: "k", OwnerID: "alice", TTL: time.Hour}
	raw, _ := json.Marshal(grant)
	s.Apply(raw, now)
	// Новый лидер восстанавливает полный TTL, даже если его локальный срок уже прошёл.
	now = now.Add(2 * time.Hour)
	s.Rebase(now)
	contender := s.Prepare(Command{Type: CommandType, ID: "2", Op: "acquire", Key: "k", OwnerID: "bob", TTL: time.Hour}, now.Add(59*time.Minute))
	raw, _ = json.Marshal(contender)
	if got := s.Apply(raw, now).Outcome; got != Held {
		t.Fatal(got)
	}
}
