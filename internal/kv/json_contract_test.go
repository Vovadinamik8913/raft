package kv

import (
	"encoding/json"
	"testing"
)

func TestSemanticJSON(t *testing.T) {
	for _, c := range []struct {
		a, b  string
		equal bool
	}{
		{`{"a":1,"b":[null,true]}`, `{"b":[null,true],"a":1.0}`, true},
		{`9007199254740993`, `9007199254740992`, false},
		{`1e100000000000000000000`, `10e99999999999999999999`, true},
		{`-0`, `0.0`, true}, {`true`, `1`, false}, {`[1,2]`, `[2,1]`, false},
		{`{"a":null}`, `{"b":null}`, false}, {`null`, `null`, true},
	} {
		if got := EqualJSON(json.RawMessage(c.a), json.RawMessage(c.b)); got != c.equal {
			t.Fatalf("%s == %s: %v", c.a, c.b, got)
		}
	}
}

func TestCASNullAndAbsence(t *testing.T) {
	var s Store
	apply := func(expected, next string) string {
		raw, _ := (CASCommand{Type: CASType, ID: "cas", Key: "x", Expected: json.RawMessage(expected), New: json.RawMessage(next)}).Encode()
		return s.Apply(raw).Outcome
	}
	if got := apply("null", "1"); got != OutcomeNotFound {
		t.Fatal(got)
	}
	s.set("x", json.RawMessage("null"))
	if got := apply("null", `{"a":1,"b":2}`); got != OutcomeOK {
		t.Fatal(got)
	}
	if got := apply(`{"b":2.0,"a":1}`, "null"); got != OutcomeOK {
		t.Fatal(got)
	}
	if value, ok := s.Get("x"); !ok || string(value.Value) != "null" {
		t.Fatal(value, ok)
	}
	if got := apply("0", "1"); got != OutcomeMismatch {
		t.Fatal(got)
	}
}
