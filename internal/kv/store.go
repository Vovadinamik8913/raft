// Package kv реализует детерминированную машину состояний. Доступ защищает State.Mu узла.
package kv

import (
	"bytes"
	"encoding/json"

	"github.com/Vovadinamik8913/raft/internal/dto"
)

const CommandType = "hashtable_post"

// NoOp фиксирует записи прошлых термов при избрании нового лидера.
const NoOp = `{"type":"noop"}`

type Command struct {
	Type string `json:"type"`
	dto.HashtablePostInput
}

func Encode(item dto.HashtablePostInput) (json.RawMessage, error) {
	return json.Marshal(Command{Type: CommandType, HashtablePostInput: item})
}

func Decode(raw json.RawMessage) (dto.HashtablePostOutput, bool) {
	var command Command
	if json.Unmarshal(raw, &command) != nil || command.Type != CommandType || !ValidValue(command.Value) {
		return dto.HashtablePostOutput{}, false
	}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || len(fields["key"]) == 0 || bytes.Equal(bytes.TrimSpace(fields["key"]), []byte("null")) {
		return dto.HashtablePostOutput{}, false
	}
	return command.HashtablePostInput, true
}

// ValidValue не преобразует JSON-числа во float64 и исключает boolean верхнего уровня по OpenAPI.
func ValidValue(value json.RawMessage) bool {
	if !json.Valid(value) {
		return false
	}
	v := bytes.TrimSpace(value)
	return v[0] != 't' && v[0] != 'f'
}

type Store struct{ values map[string]json.RawMessage }

func (s *Store) Apply(command json.RawMessage) {
	item, ok := Decode(command)
	if !ok {
		return
	}
	if s.values == nil {
		s.values = make(map[string]json.RawMessage)
	}
	s.values[item.Key] = append(json.RawMessage(nil), item.Value...)
}

func (s *Store) Get(key string) (dto.HashtablePostOutput, bool) {
	value, ok := s.values[key]
	return dto.HashtablePostOutput{Key: key, Value: append(json.RawMessage(nil), value...)}, ok
}
