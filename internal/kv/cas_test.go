package kv

import (
	"encoding/json"
	"testing"
)

func cas(key, current, next string, ttlMS, evaluatedAt int64) CASCommand {
	return CASCommand{Type: CASType, ID: "t1", Key: key,
		Current: json.RawMessage(current), Next: json.RawMessage(next), TTLMS: ttlMS, EvaluatedAt: evaluatedAt}
}

func apply(t *testing.T, s *Store, c CASCommand) *CASResult {
	t.Helper()
	raw, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return s.Apply(raw)
}

func TestCASOutcomes(t *testing.T) {
	var s Store
	s.Now = func() int64 { return 1200 }
	// создать при отсутствии
	if r := apply(t, &s, cas("x", "null", `42`, 0, 1000)); r == nil || !r.Swapped || r.Current != nil {
		t.Fatal(r)
	}
	if item, ok := s.Get("x"); !ok || string(item.Value) != "42" {
		t.Fatal(item, ok)
	}
	// заменить при совпадении, с новым TTL
	if r := apply(t, &s, cas("x", `42`, `"done"`, 500, 1100)); r == nil || !r.Swapped || string(r.Current) != "42" {
		t.Fatal(r)
	}
	if _, expiresAt, ok := s.Read("x"); !ok || expiresAt != 1600 {
		t.Fatal(expiresAt, ok)
	}
	// несовпадение значения
	if r := apply(t, &s, cas("x", `42`, `1`, 0, 1200)); r == nil || r.Swapped || string(r.Current) != `"done"` {
		t.Fatal(r)
	}
	// ожидалось значение, а ключа нет
	if r := apply(t, &s, cas("missing", `7`, `1`, 0, 1200)); r == nil || r.Swapped || r.Current != nil {
		t.Fatal(r)
	}
	// ключ существует, current=null — несовпадение
	if r := apply(t, &s, cas("x", "null", `1`, 0, 1200)); r == nil || r.Swapped || string(r.Current) != `"done"` {
		t.Fatal(r)
	}
	// удалить по совпадению
	if r := apply(t, &s, cas("x", `"done"`, "null", 0, 1300)); r == nil || !r.Swapped {
		t.Fatal(r)
	}
	if _, ok := s.Get("x"); ok {
		t.Fatal("deleted key still present")
	}
	// удаление несуществующего: current=null/next=null — успешно и без эффекта
	if r := apply(t, &s, cas("ghost", "null", "null", 0, 1300)); r == nil || !r.Swapped {
		t.Fatal(r)
	}
	// байтовое равенство: 42 != 42.0
	apply(t, &s, cas("n", "null", `42`, 0, 1000))
	if r := apply(t, &s, cas("n", `42.0`, `1`, 0, 1200)); r == nil || r.Swapped {
		t.Fatal(r)
	}
}

func TestCASExpiredKeyCountsAsAbsent(t *testing.T) {
	var s Store
	apply(t, &s, cas("x", "null", `"old"`, 100, 1000)) // истекает к 1100
	if r := apply(t, &s, cas("x", "null", `"new"`, 0, 1200)); r == nil || !r.Swapped {
		t.Fatal(r)
	}
	if item, ok := s.Get("x"); !ok || string(item.Value) != `"new"` {
		t.Fatal(item, ok)
	}
	// до истечения — конфликт
	apply(t, &s, cas("y", "null", `"old"`, 500, 1000))
	if r := apply(t, &s, cas("y", "null", `"new"`, 0, 1300)); r == nil || r.Swapped || string(r.Current) != `"old"` {
		t.Fatal(r)
	}
}

func TestCASResultCarriesIDAndKey(t *testing.T) {
	var s Store
	c := cas("x", "null", `1`, 0, 1000)
	c.ID = "id-42"
	if r := apply(t, &s, c); r == nil || r.ID != "id-42" || r.Key != "x" {
		t.Fatal(r)
	}
}

func TestApplyIgnoresUnknownCommands(t *testing.T) {
	var s Store
	if r := s.Apply(json.RawMessage(`{"type":"noop"}`)); r != nil {
		t.Fatal(r)
	}
	if r := s.Apply(json.RawMessage(`{"key":"x","value":"legacy"}`)); r != nil {
		t.Fatal(r)
	}
	if _, ok := s.Get("x"); ok {
		t.Fatal("unknown command applied")
	}
}
