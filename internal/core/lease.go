package node

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/Vovadinamik8913/raft/internal/entity"
	"github.com/Vovadinamik8913/raft/internal/kv"
	"github.com/Vovadinamik8913/raft/internal/lock"
)

var ErrNotReady = errors.New("leader_not_ready")

// Lease принимает команды только после применения NoOp текущего лидера.
// Подготовка версии и добавление в лог атомарны относительно смены роли.
func (n *RaftNode) Lease(ctx context.Context, key, owner string, ttl float64, release bool) (kv.ApplyResult, int, error) {
	n.State.Mu.Lock()
	if n.stopped {
		n.State.Mu.Unlock()
		return kv.ApplyResult{}, 0, ErrUnavailable
	}
	if n.State.State != entity.Leader {
		n.State.Mu.Unlock()
		return kv.ApplyResult{}, 0, ErrNotLeader
	}
	if n.leaderBarrier == 0 || n.lastApplied < n.leaderBarrier {
		n.State.Mu.Unlock()
		return kv.ApplyResult{}, 0, ErrNotReady
	}
	c := lock.Command{Type: lock.CommandType, ID: newCommandID(), Op: "acquire", Key: key, OwnerID: owner}
	if release {
		c.Op = "release"
	} else {
		c.TTL = time.Duration(math.Ceil(ttl * float64(time.Second)))
	}
	c = n.leases.Prepare(c, n.leaseNow())
	raw, err := json.Marshal(c)
	if err != nil {
		n.State.Mu.Unlock()
		return kv.ApplyResult{}, 0, err
	}
	return n.appendCommandLocked(ctx, raw, c.ID)
}
