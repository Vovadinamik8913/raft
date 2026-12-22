package node

import (
	"context"
	"encoding/json"

	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/entity"
	"github.com/Vovadinamik8913/raft/internal/kv"
)

// applyCommitted вызывается только под State.Mu после продвижения CommitIndex.
func (n *RaftNode) applyCommitted() {
	for n.lastApplied < n.State.CommitIndex {
		n.lastApplied++
		raw := n.State.Log[n.lastApplied-1].Command
		result := n.store.Apply(raw)
		if result == nil {
			result = n.leases.Apply(raw, n.leaseNow())
		}
		if result != nil && n.casWaiters[result.ID] {
			if n.casResults == nil {
				n.casResults = make(map[string]kv.ApplyResult)
			}
			n.casResults[result.ID] = *result
		}
		if n.State.State == entity.Leader && n.lastApplied == n.leaderBarrier {
			n.leases.Rebase(n.leaseNow())
		}
	}
}

// Put возвращает индекс только после применения записи.
func (n *RaftNode) Put(ctx context.Context, item dto.HashtablePostInput) (int, error) {
	command, err := kv.Encode(item)
	if err != nil {
		return 0, err
	}
	response, err := n.AddEntries(ctx, []json.RawMessage{command})
	return response.LastIndex, err
}

func (n *RaftNode) Get(key string) (dto.HashtablePostOutput, bool) {
	n.State.Mu.RLock()
	defer n.State.Mu.RUnlock()
	return n.store.Get(key)
}

// KVLog показывает также неподтверждённые команды, как и локальный /show_log.
func (n *RaftNode) KVLog() []dto.HashtablePostOutput {
	n.State.Mu.RLock()
	defer n.State.Mu.RUnlock()
	result := make([]dto.HashtablePostOutput, 0)
	for _, entry := range n.State.Log {
		if item, ok := kv.Decode(entry.Command); ok {
			result = append(result, item)
		}
	}
	return result
}
