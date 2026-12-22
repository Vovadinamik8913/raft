package server

import (
	"encoding/json"
	"strings"
	"testing"

	node "github.com/Vovadinamik8913/raft/internal/core"
	"github.com/Vovadinamik8913/raft/internal/entity"
)

func TestCASEndpoint(t *testing.T) {
	n, _ := node.NewRaftNode("one", nil)
	n.State.State = entity.Leader
	h := newRouter(n)
	if w := request(h, "POST", "/cas", `{"key":"x","current":null,"next":42}`); w.Code != 200 ||
		strings.TrimSpace(w.Body.String()) != `{"key":"x","swapped":true,"current":null}` {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	if w := request(h, "GET", "/query?key=x", ""); w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"key":"x","value":42}` {
		t.Fatalf("read: %d %s", w.Code, w.Body)
	}
	if w := request(h, "POST", "/cas", `{"key":"x","current":7,"next":1}`); w.Code != 200 ||
		strings.TrimSpace(w.Body.String()) != `{"key":"x","swapped":false,"current":42}` {
		t.Fatalf("mismatch: %d %s", w.Code, w.Body)
	}
	if w := request(h, "POST", "/cas", `{"key":"x","current":42,"next":"done"}`); w.Code != 200 ||
		strings.TrimSpace(w.Body.String()) != `{"key":"x","swapped":true,"current":42}` {
		t.Fatalf("swap: %d %s", w.Code, w.Body)
	}
	if w := request(h, "POST", "/cas", `{"key":"x","current":"done","next":null}`); w.Code != 200 ||
		strings.TrimSpace(w.Body.String()) != `{"key":"x","swapped":true,"current":"done"}` {
		t.Fatalf("delete: %d %s", w.Code, w.Body)
	}
	if w := request(h, "GET", "/query?key=x", ""); w.Code != 404 {
		t.Fatalf("deleted: %d %s", w.Code, w.Body)
	}
	if w := request(h, "POST", "/cas", `{"key":"t","current":null,"next":1,"ttl_ms":60000}`); w.Code != 200 {
		t.Fatalf("ttl: %d %s", w.Code, w.Body)
	}
	for _, body := range []string{
		`{}`, `{"key":"x"}`, `{"key":"x","current":1}`, `{"key":null,"current":1,"next":2}`,
		`{"key":3,"current":1,"next":2}`, `{"key":"","current":1,"next":2}`, `[]`, `null`,
		`{"key":"x","current":1,"next":2,"ttl_ms":0}`, `{"key":"x","current":1,"next":2,"ttl_ms":1.5}`,
		`{"key":"x","current":1,"next":2,"ttl_ms":"5"}`, `{"key":"x","current":1,"next":2,"ttl_ms":86400001}`,
		`{"key":"x","current":{,"next":2}`,
	} {
		if w := request(h, "POST", "/cas", body); w.Code != 422 {
			t.Fatalf("validation %s: %d %s", body, w.Code, w.Body)
		}
	}
}

func TestCASFollowerConflict(t *testing.T) {
	n, _ := node.NewRaftNode("two", nil)
	h := newRouter(n)
	w := request(h, "POST", "/cas", `{"key":"x","current":null,"next":1}`)
	if w.Code != 409 {
		t.Fatalf("follower: %d %s", w.Code, w.Body)
	}
	var body struct {
		LeaderID string `json:"leader_id"`
		Error    string `json:"error"`
	}
	if json.Unmarshal(w.Body.Bytes(), &body) != nil || body.Error == "" {
		t.Fatal(w.Body.String())
	}
}
