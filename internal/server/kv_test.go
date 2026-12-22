package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	node "github.com/Vovadinamik8913/raft/internal/core"
	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/entity"
)

func request(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(w, r)
	return w
}

func TestKVWriteReadValidation(t *testing.T) {
	n, err := node.NewRaftNode("one", nil)
	if err != nil {
		t.Fatal(err)
	}
	n.State.State = entity.Leader
	h := newRouter(n)
	for _, value := range []string{`"hello"`, `9007199254740993`, `[true,null,{}]`, `{"nested":false}`, `null`, `true`, `false`} {
		body := `{"key":"x","value":` + value + `}`
		if w := request(h, "POST", "/query", body); w.Code != 200 || strings.TrimSpace(w.Body.String()) != body {
			t.Fatalf("write %s: %d %s", value, w.Code, w.Body)
		}
		w := request(h, "GET", "/query?key=x", "")
		if w.Code != 200 || strings.TrimSpace(w.Body.String()) != body {
			t.Fatalf("read: %d %s, want %s", w.Code, w.Body, body)
		}
	}
	for _, body := range []string{`{}`, `{"key":"x"}`, `{"key":null,"value":1}`, `{"key":3,"value":1}`, `[]`, `null`, `{} {}`, `{"key":`} {
		w := request(h, "POST", "/query", body)
		if w.Code != 422 {
			t.Fatalf("validation %s: %d %s", body, w.Code, w.Body)
		}
		var v struct {
			Detail []json.RawMessage `json:"detail"`
		}
		if json.Unmarshal(w.Body.Bytes(), &v) != nil || len(v.Detail) == 0 {
			t.Fatal(w.Body.String())
		}
	}
	for _, path := range []string{"/query", "/query?key="} {
		if w := request(h, "GET", path, ""); w.Code != 422 {
			t.Fatal(w.Code, w.Body)
		}
	}
	if w := request(h, "GET", "/query?key=missing", ""); w.Code != 404 {
		t.Fatal(w.Code, w.Body)
	}
	w := request(h, "GET", "/log", "")
	var entries []json.RawMessage
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &entries) != nil || len(entries) != 7 {
		t.Fatal(w.Code, w.Body)
	}
}

func TestFollowerAppliesOnlyCommittedKV(t *testing.T) {
	n, _ := node.NewRaftNode("two", nil)
	h := newRouter(n)
	if w := request(h, "POST", "/query", `{"key":"x","value":1}`); w.Code != 409 {
		t.Fatal(w.Code, w.Body)
	}
	entries := []entity.LogEntry{
		{Term: 1, Command: json.RawMessage(`{"type":"noop"}`)},
		{Term: 1, Command: json.RawMessage(`{"type":"hashtable_post","key":"x","value":null}`)},
		{Term: 1, Command: json.RawMessage(`{"key":"x","value":"legacy"}`)},
	}
	req := dto.AppendEntriesRequest{Term: 1, LeaderID: "one", Entries: entries}
	if resp, err := n.AppendEntries(req); err != nil || !resp.Success {
		t.Fatal(resp, err)
	}
	if w := request(h, "GET", "/query?key=x", ""); w.Code != 404 {
		t.Fatal(w.Code, w.Body)
	}
	if w := request(h, "GET", "/log", ""); strings.TrimSpace(w.Body.String()) != `[{"key":"x","value":null}]` {
		t.Fatal(w.Body)
	}
	req.Entries = nil
	req.PrevLogIndex = 3
	req.PrevLogTerm = 1
	req.LeaderCommit = 3
	if resp, err := n.AppendEntries(req); err != nil || !resp.Success {
		t.Fatal(resp, err)
	}
	if w := request(h, "GET", "/query?key=x", ""); w.Code != 200 || strings.TrimSpace(w.Body.String()) != `{"key":"x","value":null}` {
		t.Fatal(w.Code, w.Body)
	}
}

func TestQueryTTLExpiry(t *testing.T) {
	n, _ := node.NewRaftNode("one", nil)
	n.State.State = entity.Leader
	h := newRouter(n)
	if w := request(h, "POST", "/query", `{"key":"ephemeral","value":"soon","ttl_ms":1}`); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	time.Sleep(20 * time.Millisecond)
	if w := request(h, "GET", "/query?key=ephemeral", ""); w.Code != 404 {
		t.Fatal(w.Code, w.Body)
	}
	if w := request(h, "POST", "/query", `{"key":"steady","value":"forever"}`); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	if w := request(h, "POST", "/query", `{"key":"bad","value":1,"ttl_ms":0}`); w.Code != 422 {
		t.Fatal(w.Code, w.Body)
	}
}

func TestAPIDocumentation(t *testing.T) {
	n, _ := node.NewRaftNode("one", nil)
	h := newRouter(n)
	w := request(h, "GET", "/openapi.json", "")
	var spec struct {
		OpenAPI string         `json:"openapi"`
		Paths   map[string]any `json:"paths"`
	}
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &spec) != nil || spec.OpenAPI != "3.1.0" || len(spec.Paths) != 5 {
		t.Fatal(w.Code, w.Body)
	}
	w = request(h, "GET", "/docs", "")
	if w.Code != 200 || !strings.Contains(w.Body.String(), "SwaggerUIBundle") || !strings.Contains(w.Body.String(), "/openapi.json") {
		t.Fatal(w.Code, w.Body)
	}
}
