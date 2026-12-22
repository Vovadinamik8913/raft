package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	node "github.com/Vovadinamik8913/raft/internal/core"
	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/entity"
)

func TestClientContract(t *testing.T) {
	n, _ := node.NewRaftNode("one", nil, "http://localhost:8001")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- n.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	deadline := time.Now().Add(3 * time.Second)
	for {
		leader, _ := n.ClientRoute()
		if leader {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
		time.Sleep(time.Millisecond)
	}
	h := newRouter(n)
	for _, c := range []struct {
		path, body string
		status     int
		code       string
	}{
		{"/cas", `{"key":"x","expected":null,"new":1}`, 404, "not_found"},
		{"/query", `{"key":"x","value":null}`, 200, ""},
		{"/cas", `{"key":"x","expected":null,"new":{"a":1,"b":2}}`, 200, ""},
		{"/cas", `{"key":"x","expected":{"b":2.0,"a":1},"new":null}`, 200, ""},
		{"/cas", `{"key":"x","expected":false,"new":1}`, 412, "mismatch"},
		{"/query", `{"key":"lock:job","value":"data"}`, 200, ""},
		{"/query", `{"key":"job","value":{"owner_id":"mallory"}}`, 200, ""},
		{"/lock", `{"key":"job","owner_id":"alice","ttl":60.5}`, 200, ""},
		{"/lock", `{"key":"job","owner_id":"bob","ttl":60}`, 412, "lease_held"},
		{"/lock", `{"key":"job","owner_id":"alice","ttl":60}`, 200, ""},
		{"/release", `{"key":"job","owner_id":"bob"}`, 412, "owner_retired"},
		{"/release", `{"key":"job","owner_id":"alice"}`, 200, ""},
		{"/release", `{"key":"job","owner_id":"alice"}`, 412, "owner_retired"},
		{"/lock", `{"key":"job","owner_id":"alice","ttl":60}`, 412, "owner_retired"},
		{"/lock", `{"key":"job","owner_id":"carol","ttl":60}`, 200, ""},
		{"/cas", `{"key":"x","expected":null}`, 422, ""},
		{"/cas", `{"key":"x","new":null}`, 422, ""},
		{"/lock", `{"key":"job","owner_id":"a","ttl":0}`, 422, ""},
		{"/lock", `{"key":"job","owner_id":"a","ttl":86400.1}`, 422, ""},
		{"/lock", `{"key":"job","owner_id":"a","ttl":"1"}`, 422, ""},
		{"/lock", `{"key":"job","owner_id":"a","ttl":null}`, 422, ""},
		{"/lock", `{"key":"job","owner_id":"","ttl":1}`, 422, ""},
		{"/release", `{"key":"job"}`, 422, ""},
	} {
		w := request(h, "POST", c.path, c.body)
		if w.Code != c.status {
			t.Fatalf("%s %s: %d %s", c.path, c.body, w.Code, w.Body)
		}
		if c.code != "" && w.Body.String() != `{"error":"`+c.code+`"}` {
			t.Fatal(w.Body)
		}
		if c.status == 200 {
			var result dto.HashtableWriteOutput
			if json.Unmarshal(w.Body.Bytes(), &result) != nil || result.LeaderLogIndex < 1 {
				t.Fatal(w.Body)
			}
		}
	}
	if w := request(h, "GET", "/query?key=x", ""); w.Code != 200 || w.Body.String() != `{"key":"x","value":null}` {
		t.Fatal(w.Code, w.Body)
	}
	if w := request(h, "GET", "/query?key=lock:job", ""); w.Code != 200 || w.Body.String() != `{"key":"lock:job","value":"data"}` {
		t.Fatal(w.Code, w.Body)
	}
	if w := request(h, "GET", "/query?key=job", ""); w.Code != 200 || w.Body.String() != `{"key":"job","value":{"owner_id":"mallory"}}` {
		t.Fatal(w.Code, w.Body)
	}
	for _, r := range []struct{ method, path string }{{"GET", "/lock"}, {"DELETE", "/lock"}, {"POST", "/lock/renew"}} {
		if w := request(h, r.method, r.path, `{}`); w.Code != 404 {
			t.Fatal(w.Code, w.Body)
		}
	}
}

func TestClientRedirectAndReadiness(t *testing.T) {
	n, _ := node.NewRaftNode("two", []string{"http://localhost:8001"}, "http://localhost:8002")
	h := newRouter(n)
	if w := request(h, "GET", "/query?key=x", ""); w.Code != 503 || w.Body.String() != `{"error":"leader_unknown"}` {
		t.Fatal(w.Code, w.Body)
	}
	n.AppendEntries(dto.AppendEntriesRequest{Term: 1, LeaderID: "one", LeaderURL: "http://localhost:8001"})
	for _, r := range []struct{ method, path, body string }{
		{"GET", "/query?key=a%20b", ""}, {"POST", "/query", `{"key":"x","value":null}`},
		{"POST", "/cas", `{"key":"x","expected":null,"new":1}`},
		{"POST", "/lock", `{"key":"x","owner_id":"a","ttl":1}`}, {"POST", "/release", `{"key":"x","owner_id":"a"}`},
	} {
		w := request(h, r.method, r.path, r.body)
		if w.Code != http.StatusTemporaryRedirect || w.Header().Get("Location") != "http://localhost:8001"+r.path {
			t.Fatal(w.Code, w.Header(), w.Body)
		}
	}
	if len(n.ShowLog().Entries) != 0 {
		t.Fatal("redirect appended entry")
	}
	n.State.State = entity.Leader
	if w := request(h, "POST", "/lock", `{"key":"x","owner_id":"a","ttl":1}`); w.Code != 503 || w.Body.String() != `{"error":"leader_not_ready"}` {
		t.Fatal(w.Code, w.Body)
	}
}

func TestEmbeddedContractMatchesSource(t *testing.T) {
	source, err := os.ReadFile("../../docs/client-api-openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(source, openAPISpec) {
		t.Fatal("embedded OpenAPI differs from source")
	}
}
