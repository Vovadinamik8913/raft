package kv

import (
	"encoding/json"
	"testing"
	"time"
)

func TestVersionedCASAndTTL(t *testing.T) {
	var s Store
	now := time.Now()
	owner := json.RawMessage(`"alice"`)
	create := Condition{Exists: false}
	write := Mutation{Value: owner, TTL: time.Second}
	if got := s.CompareAndSwap("job", create, write, now); got != OutcomeOK {
		t.Fatal(got)
	}
	original, ok := s.Inspect("job")
	if !ok || original.Version == 0 {
		t.Fatal(original, ok)
	}
	if got := s.CompareAndSwap("job", create, Mutation{Value: json.RawMessage(`"bob"`)}, now); got != OutcomeMismatch {
		t.Fatal(got)
	}
	if version := s.ExpiredVersion("job", now.Add(time.Second-time.Nanosecond)); version != 0 {
		t.Fatal(version)
	}
	if version := s.ExpiredVersion("job", now.Add(time.Second)); version != original.Version {
		t.Fatal(version)
	}
	// Продление меняет версию даже при записи того же значения.
	condition := Condition{Exists: true, Value: owner, Version: original.Version}
	if got := s.CompareAndSwap("job", condition, write, now.Add(time.Second/2)); got != OutcomeOK {
		t.Fatal(got)
	}
	if _, ok := s.DeleteVersion("job", original.Version); ok {
		t.Fatal("stale expiry removed renewed lease")
	}
	if got := s.CompareAndSwap("job", condition, Mutation{Delete: true}, now); got != OutcomeMismatch {
		t.Fatal(got)
	}
	renewed, _ := s.Inspect("job")
	if renewed.Version == original.Version || !renewed.Deadline.Equal(now.Add(1500*time.Millisecond)) {
		t.Fatal(renewed)
	}
	if old, ok := s.DeleteVersion("job", renewed.Version); !ok || string(old.Value) != string(owner) {
		t.Fatal(old, ok)
	}
	if _, ok := s.Inspect("job"); ok {
		t.Fatal("key survived deletion")
	}
	// Повторный захват той же строкой не возвращает старую версию (защита от ABA).
	if got := s.CompareAndSwap("job", create, write, now); got != OutcomeOK {
		t.Fatal(got)
	}
	if got := s.CompareAndSwap("job", condition, Mutation{Delete: true}, now); got != OutcomeMismatch {
		t.Fatal(got)
	}
}

func TestCASPresenceIsIndependentOfNull(t *testing.T) {
	var s Store
	now := time.Now()
	if got := s.CompareAndSwap("x", Condition{Exists: true, Value: json.RawMessage("null")}, Mutation{Value: json.RawMessage("1")}, now); got != OutcomeNotFound {
		t.Fatal(got)
	}
	if got := s.CompareAndSwap("x", Condition{}, Mutation{Value: json.RawMessage("null")}, now); got != OutcomeOK {
		t.Fatal(got)
	}
	if got := s.CompareAndSwap("x", Condition{Exists: true, Value: json.RawMessage("null")}, Mutation{Value: json.RawMessage("null")}, now); got != OutcomeOK {
		t.Fatal(got)
	}
	if r, ok := s.Inspect("x"); !ok || string(r.Value) != "null" {
		t.Fatal(r, ok)
	}
}

func TestRebaseOnlyTouchesTTLDeadlines(t *testing.T) {
	var s Store
	now := time.Now()
	s.CompareAndSwap("lease", Condition{}, Mutation{Value: json.RawMessage("true"), TTL: time.Minute}, now)
	s.CompareAndSwap("data", Condition{}, Mutation{Value: json.RawMessage("null")}, now)
	before, _ := s.Inspect("lease")
	s.RebaseTTLs(now.Add(time.Hour))
	after, _ := s.Inspect("lease")
	data, _ := s.Inspect("data")
	if !after.Deadline.Equal(now.Add(time.Hour+time.Minute)) || after.Version != before.Version || !data.Deadline.IsZero() {
		t.Fatal(after, data)
	}
}
