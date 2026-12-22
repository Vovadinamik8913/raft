package kv

import (
	"encoding/json"
	"testing"

	"github.com/Vovadinamik8913/raft/internal/dto"
)

func TestPutWithTTLExpiresLazily(t *testing.T) {
	var s Store
	s.Now = func() int64 { return 1000 }
	command, err := Encode(dto.HashtablePostInput{Key: "x", Value: json.RawMessage(`1`)}, 100, 1000)
	if err != nil {
		t.Fatal(err)
	}
	s.Apply(command)
	if _, ok := s.Get("x"); !ok {
		t.Fatal("fresh ttl value missing")
	}
	value, expiresAt, ok := s.Read("x")
	if !ok || string(value) != "1" || expiresAt != 1100 {
		t.Fatal(value, expiresAt, ok)
	}
	s.Now = func() int64 { return 1100 }
	if _, _, ok := s.Read("x"); ok {
		t.Fatal("expired value still readable")
	}
	if _, ok := s.Get("x"); ok {
		t.Fatal("expired value still gettable")
	}
}

func TestPutWithoutTTLHasNoExpiry(t *testing.T) {
	var s Store
	s.Now = func() int64 { return 1 << 40 }
	command, err := Encode(dto.HashtablePostInput{Key: "x", Value: json.RawMessage(`"v"`)}, 0, 1<<40)
	if err != nil {
		t.Fatal(err)
	}
	s.Apply(command)
	if value, expiresAt, ok := s.Read("x"); !ok || string(value) != `"v"` || expiresAt != 0 {
		t.Fatal(value, expiresAt, ok)
	}
}
