// Package kv реализует детерминированную машину состояний. Доступ защищает State.Mu узла.
package kv

import (
	"bytes"
	"encoding/json"
	"time"

	"github.com/Vovadinamik8913/raft/internal/dto"
)

const CommandType = "hashtable_post"

// NoOp фиксирует записи прошлых термов при избрании нового лидера.
const NoOp = `{"type":"noop"}`

// Command — реплицируемая форма записи KV. TTLMS и EvaluatedAt задают срок
// действия ключа: expires_at = evaluated_at + ttl_ms (unix мс) вычисляется
// одинаково на всех репликах.
type Command struct {
	Type string `json:"type"`
	dto.HashtablePostInput
	TTLMS       int64 `json:"ttl_ms,omitempty"`
	EvaluatedAt int64 `json:"evaluated_at,omitempty"`
}

// Encode кодирует команду записи; ttlMS=0 — ключ без срока действия.
func Encode(item dto.HashtablePostInput, ttlMS, evaluatedAt int64) (json.RawMessage, error) {
	return json.Marshal(Command{Type: CommandType, HashtablePostInput: item, TTLMS: ttlMS, EvaluatedAt: evaluatedAt})
}

func decodeCommand(raw json.RawMessage) (Command, bool) {
	var command Command
	if json.Unmarshal(raw, &command) != nil || command.Type != CommandType || !ValidValue(command.Value) {
		return Command{}, false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields["key"]) == 0 || bytes.Equal(bytes.TrimSpace(fields["key"]), []byte("null")) {
		return Command{}, false
	}
	return command, true
}

func Decode(raw json.RawMessage) (dto.HashtablePostOutput, bool) {
	command, ok := decodeCommand(raw)
	if !ok {
		return dto.HashtablePostOutput{}, false
	}
	return command.HashtablePostInput, true
}

// ValidValue допускает любой JSON, не преобразуя числа во float64.
func ValidValue(value json.RawMessage) bool {
	return json.Valid(value)
}

// entry — значение ключа и срок действия в unix-мс; 0 — бессрочно.
type entry struct {
	Value     json.RawMessage
	ExpiresAt int64
}

type Store struct {
	values map[string]entry

	// Now подменяет часы в тестах; nil — системное время.
	Now func() int64
}

func (s *Store) now() int64 {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now().UnixMilli()
}

// Apply применяет команду лога и возвращает результат CAS-команды, если она ею является.
func (s *Store) Apply(command json.RawMessage) *CASResult {
	var head struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(command, &head) != nil {
		return nil
	}
	switch head.Type {
	case CommandType:
		if command, ok := decodeCommand(command); ok {
			s.set(command.Key, command.Value, command.TTLMS, command.EvaluatedAt)
		}
		return nil
	case CASType:
		return s.applyCAS(command)
	default:
		return nil
	}
}

func (s *Store) set(key string, value json.RawMessage, ttlMS, evaluatedAt int64) {
	if s.values == nil {
		s.values = make(map[string]entry)
	}
	item := entry{Value: append(json.RawMessage(nil), bytes.TrimSpace(value)...)}
	if ttlMS > 0 && evaluatedAt > 0 {
		item.ExpiresAt = evaluatedAt + ttlMS
	}
	s.values[key] = item
}

// Read возвращает значение и срок действия; истёкший ключ читается как отсутствующий.
func (s *Store) Read(key string) (json.RawMessage, int64, bool) {
	item, ok := s.values[key]
	if !ok || (item.ExpiresAt != 0 && item.ExpiresAt <= s.now()) {
		return nil, 0, false
	}
	return append(json.RawMessage(nil), item.Value...), item.ExpiresAt, true
}

func (s *Store) Get(key string) (dto.HashtablePostOutput, bool) {
	value, _, ok := s.Read(key)
	if !ok {
		return dto.HashtablePostOutput{}, false
	}
	return dto.HashtablePostOutput{Key: key, Value: value}, true
}
