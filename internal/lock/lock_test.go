package lock

import (
	"encoding/json"
	"testing"
)

func TestInputsShape(t *testing.T) {
	acquire := AcquireInput("job", "alice", 5000)
	if acquire.Key != "lock:job" || string(acquire.Current) != "null" ||
		string(acquire.Next) != `"alice"` || acquire.TTLMS != 5000 {
		t.Fatal(acquire)
	}
	renew := RenewInput("job", "alice", 5000)
	if string(renew.Current) != `"alice"` || string(renew.Next) != `"alice"` || renew.TTLMS != 5000 {
		t.Fatal(renew)
	}
	release := ReleaseInput("job", "alice")
	if string(release.Current) != `"alice"` || string(release.Next) != "null" || release.TTLMS != 0 {
		t.Fatal(release)
	}
}

func TestHolder(t *testing.T) {
	if holder, ok := Holder(json.RawMessage(`"alice"`)); !ok || holder != "alice" {
		t.Fatal(holder, ok)
	}
	if _, ok := Holder(json.RawMessage(`42`)); ok {
		t.Fatal("non-string holder accepted")
	}
	if _, ok := Holder(nil); ok {
		t.Fatal("nil holder accepted")
	}
}
