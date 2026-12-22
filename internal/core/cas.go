package node

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/Vovadinamik8913/raft/internal/kv"
)

// CAS реплицирует атомарное сравнение с заменой и возвращает его исход.
func (n *RaftNode) CAS(ctx context.Context, key string, expected, newValue json.RawMessage) (kv.ApplyResult, int, error) {
	command := kv.CASCommand{Type: kv.CASType, ID: newCommandID(), Key: key, Expected: expected, New: newValue}
	raw, err := command.Encode()
	if err != nil {
		return kv.ApplyResult{}, 0, err
	}
	return n.appendCommand(ctx, raw, command.ID)
}

func (n *RaftNode) appendCommand(ctx context.Context, raw json.RawMessage, id string) (kv.ApplyResult, int, error) {
	n.State.Mu.Lock()
	return n.appendCommandLocked(ctx, raw, id)
}

func (n *RaftNode) appendCommandLocked(ctx context.Context, raw json.RawMessage, id string) (kv.ApplyResult, int, error) {
	if n.casWaiters == nil {
		n.casWaiters = make(map[string]bool)
	}
	n.casWaiters[id] = true
	response, err := n.addEntriesLocked(ctx, []json.RawMessage{raw})
	n.State.Mu.Lock()
	result, found := n.casResults[id]
	delete(n.casResults, id)
	delete(n.casWaiters, id)
	n.State.Mu.Unlock()
	if found {
		return result, response.LastIndex, nil
	}
	if err != nil {
		return kv.ApplyResult{}, response.LastIndex, err
	}
	return kv.ApplyResult{}, response.LastIndex, errors.New("apply_timeout")
}

// newCommandID генерирует уникальный идентификатор CAS-команды.
func newCommandID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return time.Now().Format("20060102150405.000000000")
	}
	return hex.EncodeToString(b[:])
}
