package kv

import (
	"bytes"
	"encoding/json"
)

// CASType — команда compare-and-swap: атомарная запись при совпадении значения.
const CASType = "cas"

// CASCommand — реплицируемая форма compare-and-swap. Current равен null, если
// ожидается отсутствие ключа; Next равен null для удаления ключа. EvaluatedAt —
// метка времени лидера (unix мс), по которой все реплики одинаково проверяют
// истечение TTL: ключ, чей срок истёк к EvaluatedAt, считается отсутствующим.
type CASCommand struct {
	Type        string          `json:"type"`
	ID          string          `json:"id"`
	Key         string          `json:"key"`
	Current     json.RawMessage `json:"current"`
	Next        json.RawMessage `json:"next"`
	TTLMS       int64           `json:"ttl_ms,omitempty"`
	EvaluatedAt int64           `json:"evaluated_at"`
}

// Encode сериализует команду для записи в лог Raft.
func (c CASCommand) Encode() (json.RawMessage, error) {
	return json.Marshal(c)
}

// CASResult — результат применения CAS-команды: Swapped равен true при замене,
// Current — фактическое значение ключа на момент применения (nil — ключа нет).
type CASResult struct {
	ID      string
	Key     string
	Swapped bool
	Current json.RawMessage
}

// isNullJSON сообщает, что значение отсутствует или является JSON null.
func isNullJSON(raw json.RawMessage) bool {
	return raw == nil || bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

// applyCAS детерминированно применяет команду compare-and-swap.
func (s *Store) applyCAS(raw json.RawMessage) *CASResult {
	var command CASCommand
	result := &CASResult{}
	if json.Unmarshal(raw, &command) != nil || command.Type != CASType {
		return result
	}
	result.ID, result.Key = command.ID, command.Key
	stored, present := s.values[command.Key]
	if present && stored.ExpiresAt != 0 && stored.ExpiresAt <= command.EvaluatedAt {
		present = false
	}
	if present {
		result.Current = append(json.RawMessage(nil), stored.Value...)
	}
	matches := present && !isNullJSON(command.Current) &&
		bytes.Equal(bytes.TrimSpace(command.Current), bytes.TrimSpace(stored.Value))
	switch {
	case !present && isNullJSON(command.Current), matches:
		result.Swapped = true
		s.write(command)
	}
	return result
}

// write записывает новое значение с TTL или удаляет ключ, если Next равен null.
func (s *Store) write(command CASCommand) {
	if isNullJSON(command.Next) {
		delete(s.values, command.Key)
		return
	}
	s.set(command.Key, command.Next, command.TTLMS, command.EvaluatedAt)
}
