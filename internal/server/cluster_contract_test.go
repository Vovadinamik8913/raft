package server

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	node "github.com/Vovadinamik8913/raft/internal/core"
)

func TestClusterLeaseSurvivesLeaderChange(t *testing.T) {
	const count = 3
	nodes := make([]*node.RaftNode, count)
	servers := make([]*httptest.Server, count)
	cancels := make([]context.CancelFunc, count)
	done := make([]chan error, count)
	for i := range servers {
		servers[i] = httptest.NewUnstartedServer(nil)
	}
	t.Cleanup(func() {
		for _, cancel := range cancels {
			if cancel != nil {
				cancel()
			}
		}
		for _, ch := range done {
			if ch != nil {
				if err := <-ch; err != nil {
					t.Error(err)
				}
			}
		}
		for _, srv := range servers {
			srv.Close()
		}
	})
	for i := range nodes {
		peers := make([]string, 0, count-1)
		for j, srv := range servers {
			if i != j {
				peers = append(peers, "http://"+srv.Listener.Addr().String())
			}
		}
		var err error
		nodes[i], err = node.NewRaftNode(fmt.Sprint(i), peers, "http://"+servers[i].Listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		servers[i].Config.Handler = newRouter(nodes[i])
		servers[i].Start()
	}
	for i, n := range nodes {
		ctx, cancel := context.WithCancel(context.Background())
		cancels[i] = cancel
		done[i] = make(chan error, 1)
		go func(n *node.RaftNode, ch chan error) { ch <- n.Run(ctx) }(n, done[i])
	}
	findLeader := func(excluded int) int {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			for i, n := range nodes {
				if i == excluded {
					continue
				}
				if leader, _ := n.ClientRoute(); leader {
					return i
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatal("leader election timed out")
		return -1
	}
	leader := findLeader(-1)
	// Лидер может быть виден до фиксации его NoOp: повторяем только явный отказ
	// leader_not_ready, при котором команда ещё не принята.
	acquire := func(i int, owner string) int {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			w := request(servers[i].Config.Handler, "POST", "/lock", `{"key":"job","owner_id":"`+owner+`","ttl":60}`)
			if w.Code == 503 && w.Body.String() == `{"error":"leader_not_ready"}` && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
				continue
			}
			if w.Code != 200 && w.Code != 412 {
				t.Fatalf("lock: %d %s", w.Code, w.Body)
			}
			return w.Code
		}
	}
	if code := acquire(leader, "alice"); code != 200 {
		t.Fatal(code)
	}
	// Followers узнают адрес лидера через настоящий AppendEntries.
	follower := (leader + 1) % count
	deadline := time.Now().Add(3 * time.Second)
	for {
		w := request(servers[follower].Config.Handler, "GET", "/query?key=x", "")
		if w.Code == 307 {
			if w.Header().Get("Location") != servers[leader].URL+"/query?key=x" {
				t.Fatal(w.Header())
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("follower did not learn leader URL")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancels[leader]()
	if err := <-done[leader]; err != nil {
		t.Fatal(err)
	}
	done[leader] = nil
	servers[leader].Close()
	next := findLeader(leader)
	if code := acquire(next, "bob"); code != 412 {
		t.Fatal("live lease acquired by another owner", code)
	}
	if code := acquire(next, "alice"); code != 200 {
		t.Fatal("owner could not renew", code)
	}
}
