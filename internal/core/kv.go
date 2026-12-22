package node

import (
	"context"
	"encoding/json"

	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/kv"
)

// applyCommitted вызывается только под State.Mu после продвижения CommitIndex.
func (n *RaftNode) applyCommitted() {
	for n.lastApplied < n.State.CommitIndex {
		n.lastApplied++
		if result := n.store.Apply(n.State.Log[n.lastApplied-1].Command); result != nil && n.casWaiters[result.ID] {
			if n.casResults == nil {
				n.casResults = make(map[string]kv.CASResult)
			}
			n.casResults[result.ID] = *result
		}
	}
}

// Put реплицирует запись ключа; ttlMS=0 — без срока действия.
func (n *RaftNode) Put(ctx context.Context, item dto.HashtablePostInput, ttlMS int64) error {
	command, err := kv.Encode(item, ttlMS, n.now())
	if err != nil {
		return err
	}
	_, err = n.AddEntries(ctx, []json.RawMessage{command})
	return err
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
