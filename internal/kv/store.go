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

// Command — реплицируемая форма записи KV без срока действия.
type Command struct {
	Type string `json:"type"`
	dto.HashtablePostInput
}

func Encode(item dto.HashtablePostInput) (json.RawMessage, error) {
	return json.Marshal(Command{Type: CommandType, HashtablePostInput: item})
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

type Store struct {
	values   map[string]Record
	revision uint64
}

// Apply вызывается под State.Mu; результат нужен только условным командам.
func (s *Store) Apply(raw json.RawMessage) *ApplyResult {
	var head struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(raw, &head) != nil {
		return nil
	}
	switch head.Type {
	case CommandType:
		if command, ok := decodeCommand(raw); ok {
			s.set(command.Key, command.Value)
		}
	case CASType:
		return s.applyCAS(raw)
	}
	return nil
}

func (s *Store) set(key string, value json.RawMessage) {
	s.write(key, bytes.TrimSpace(value), 0, time.Time{})
}

func (s *Store) Get(key string) (dto.HashtablePostOutput, bool) {
	record, ok := s.Inspect(key)
	return dto.HashtablePostOutput{Key: key, Value: record.Value}, ok
}
