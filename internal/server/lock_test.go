package server

import (
	"strings"
	"testing"
	"time"

	node "github.com/Vovadinamik8913/raft/internal/core"
	"github.com/Vovadinamik8913/raft/internal/entity"
)

func TestLockEndpoints(t *testing.T) {
	n, _ := node.NewRaftNode("one", nil)
	n.State.State = entity.Leader
	h := newRouter(n)
	if w := request(h, "POST", "/lock", `{"name":"job","holder":"alice","ttl_ms":60000}`); w.Code != 200 ||
		strings.TrimSpace(w.Body.String()) != `{"acquired":true,"name":"job","holder":"alice","ttl_ms":60000}` {
		t.Fatalf("acquire: %d %s", w.Code, w.Body)
	}
	if w := request(h, "GET", "/lock?name=job", ""); w.Code != 200 {
		t.Fatalf("status: %d %s", w.Code, w.Body)
	}
	if w := request(h, "POST", "/lock", `{"name":"job","holder":"bob","ttl_ms":60000}`); w.Code != 409 ||
		strings.TrimSpace(w.Body.String()) != `{"acquired":false,"name":"job","holder":"alice"}` {
		t.Fatalf("second acquire: %d %s", w.Code, w.Body)
	}
	if w := request(h, "POST", "/lock/renew", `{"name":"job","holder":"bob","ttl_ms":60000}`); w.Code != 409 ||
		strings.TrimSpace(w.Body.String()) != `{"error":"lock is held by another holder or expired","name":"job","holder":"alice"}` {
		t.Fatalf("renew other: %d %s", w.Code, w.Body)
	}
	if w := request(h, "POST", "/lock/renew", `{"name":"job","holder":"alice","ttl_ms":60000}`); w.Code != 200 ||
		strings.TrimSpace(w.Body.String()) != `{"name":"job","holder":"alice","ttl_ms":60000}` {
		t.Fatalf("renew: %d %s", w.Code, w.Body)
	}
	if w := request(h, "DELETE", "/lock", `{"name":"job","holder":"bob"}`); w.Code != 409 {
		t.Fatalf("release other: %d %s", w.Code, w.Body)
	}
	if w := request(h, "DELETE", "/lock", `{"name":"job","holder":"alice"}`); w.Code != 200 ||
		strings.TrimSpace(w.Body.String()) != `{"released":true,"name":"job","holder":"alice"}` {
		t.Fatalf("release: %d %s", w.Code, w.Body)
	}
	if w := request(h, "GET", "/lock?name=job", ""); w.Code != 404 {
		t.Fatalf("status after release: %d %s", w.Code, w.Body)
	}
	if w := request(h, "DELETE", "/lock", `{"name":"job","holder":"alice"}`); w.Code != 409 {
		t.Fatalf("release free: %d %s", w.Code, w.Body)
	}
}

func TestLockExpiryMakesItAcquirable(t *testing.T) {
	n, _ := node.NewRaftNode("one", nil)
	n.State.State = entity.Leader
	h := newRouter(n)
	if w := request(h, "POST", "/lock", `{"name":"job","holder":"alice","ttl_ms":1}`); w.Code != 200 {
		t.Fatalf("acquire: %d %s", w.Code, w.Body)
	}
	time.Sleep(20 * time.Millisecond)
	if w := request(h, "POST", "/lock", `{"name":"job","holder":"bob","ttl_ms":60000}`); w.Code != 200 {
		t.Fatalf("acquire after expiry: %d %s", w.Code, w.Body)
	}
}

func TestLockValidation(t *testing.T) {
	n, _ := node.NewRaftNode("one", nil)
	n.State.State = entity.Leader
	h := newRouter(n)
	for _, r := range []struct{ method, path, body string }{
		{"POST", "/lock", `{}`},
		{"POST", "/lock", `{"name":"job","holder":"alice"}`},
		{"POST", "/lock", `{"name":"","holder":"alice","ttl_ms":1}`},
		{"POST", "/lock", `{"name":"job","holder":"","ttl_ms":1}`},
		{"POST", "/lock", `{"name":"job","holder":"alice","ttl_ms":0}`},
		{"POST", "/lock", `{"name":"job","holder":"alice","ttl_ms":-1}`},
		{"POST", "/lock", `{"name":3,"holder":"alice","ttl_ms":1}`},
		{"POST", "/lock", `[]`},
		{"POST", "/lock/renew", `{"name":"job","holder":"alice"}`},
		{"DELETE", "/lock", `{"name":"job"}`},
		{"DELETE", "/lock", `{"name":"job","holder":""}`},
	} {
		if w := request(h, r.method, r.path, r.body); w.Code != 422 {
			t.Fatalf("validation %v: %d %s", r, w.Code, w.Body)
		}
	}
	if w := request(h, "GET", "/lock", ""); w.Code != 422 {
		t.Fatalf("get validation: %d %s", w.Code, w.Body)
	}
	if w := request(h, "GET", "/lock?name=", ""); w.Code != 422 {
		t.Fatalf("get empty: %d %s", w.Code, w.Body)
	}
}
