package kv

import (
	"encoding/json"
	"time"
)

const CASType = "cas"
const (
	OutcomeOK       = "ok"
	OutcomeNotFound = "not_found"
	OutcomeMismatch = "mismatch"
)

type CASCommand struct {
	Type     string          `json:"type"`
	ID       string          `json:"id"`
	Key      string          `json:"key"`
	Expected json.RawMessage `json:"expected"`
	New      json.RawMessage `json:"new"`
}

func (c CASCommand) Encode() (json.RawMessage, error) { return json.Marshal(c) }

type ApplyResult struct{ ID, Outcome string }

func (s *Store) applyCAS(raw json.RawMessage) *ApplyResult {
	var c CASCommand
	if json.Unmarshal(raw, &c) != nil || c.ID == "" || !ValidValue(c.Expected) || !ValidValue(c.New) {
		return nil
	}
	// HTTP CAS требует существующий ключ. Внутренний CAS также умеет
	// создавать отсутствующие записи для построения блокировок.
	outcome := s.CompareAndSwap(c.Key, Condition{Exists: true, Value: c.Expected}, Mutation{Value: c.New}, time.Time{})
	return &ApplyResult{ID: c.ID, Outcome: outcome}
}
