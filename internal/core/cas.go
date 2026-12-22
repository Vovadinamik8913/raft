package node

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/kv"
)

// CAS выполняет команду compare-and-swap через Raft: лидер вшивает в команду
// метку времени evaluated_at и уникальный ID, реплицирует её и после фиксации
// возвращает результат применения. Если фиксация успела произойти к моменту
// таймаута или потери лидерства, возвращается фактический результат, иначе —
// ошибка AddEntries.
func (n *RaftNode) CAS(ctx context.Context, key string, current, next json.RawMessage, ttlMS int64) (kv.CASResult, error) {
	command := kv.CASCommand{Type: kv.CASType, ID: newCommandID(), Key: key,
		Current: current, Next: next, TTLMS: ttlMS, EvaluatedAt: n.now()}
	raw, err := command.Encode()
	if err != nil {
		return kv.CASResult{}, err
	}
	n.State.Mu.Lock()
	if n.casWaiters == nil {
		n.casWaiters = make(map[string]bool)
	}
	n.casWaiters[command.ID] = true
	n.State.Mu.Unlock()
	_, err = n.AddEntries(ctx, []json.RawMessage{raw})
	n.State.Mu.Lock()
	result, found := n.casResults[command.ID]
	delete(n.casResults, command.ID)
	delete(n.casWaiters, command.ID)
	n.State.Mu.Unlock()
	if found {
		return result, nil
	}
	if err != nil {
		return kv.CASResult{}, err
	}
	return kv.CASResult{}, errors.New("cas result not recorded")
}

// CASInput выполняет compare-and-swap по входу клиентского API.
func (n *RaftNode) CASInput(ctx context.Context, input dto.CASInput) (kv.CASResult, error) {
	return n.CAS(ctx, input.Key, input.Current, input.Next, input.TTLMS)
}

// ReadKey читает локальное подтверждённое значение ключа и срок его действия.
func (n *RaftNode) ReadKey(key string) (json.RawMessage, int64, bool) {
	n.State.Mu.RLock()
	defer n.State.Mu.RUnlock()
	return n.store.Read(key)
}

// newCommandID генерирует уникальный идентификатор CAS-команды.
func newCommandID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return time.Now().Format("20060102150405.000000000")
	}
	return hex.EncodeToString(b[:])
}
