package kv

import (
	"encoding/json"
	"time"
)

// Record хранит значение и версию ресурса. TTL=0 означает бессрочную запись.
// Deadline — локальные монотонные часы; он не участвует в сравнении реплик.
type Record struct {
	Value    json.RawMessage
	Version  uint64
	TTL      time.Duration
	Deadline time.Time
}

// Condition явно различает отсутствие ключа и сохранённый JSON null.
// Version=0 отключает проверку версии (публичный CAS сравнивает значения).
type Condition struct {
	Exists  bool
	Value   json.RawMessage
	Version uint64
}

// Mutation разделяет удаление и запись JSON null. TTL используется внутренними
// арендами; публичный KV API записывает бессрочные значения.
type Mutation struct {
	Value  json.RawMessage
	Delete bool
	TTL    time.Duration
}

// Inspect возвращает копию записи, включая ещё не применённое истечение TTL.
// Реплики не удаляют ключ по собственным часам: решение принимает лидер,
// а условное удаление версии применяется на всех репликах через Raft.
func (s *Store) Inspect(key string) (Record, bool) {
	record, ok := s.values[key]
	record.Value = append(json.RawMessage(nil), record.Value...)
	return record, ok
}

// CompareAndSwap — внутренний примитив из главы 9 Бёрнса: создание при
// отсутствии, сравнение значения/версии, запись с TTL либо удаление.
// Вызывается под State.Mu при применении подтверждённой команды.
func (s *Store) CompareAndSwap(key string, expected Condition, next Mutation, now time.Time) string {
	stored, present := s.values[key]
	if expected.Exists && !present {
		return OutcomeNotFound
	}
	if present != expected.Exists || (present && (!EqualJSON(stored.Value, expected.Value) ||
		(expected.Version != 0 && stored.Version != expected.Version))) {
		return OutcomeMismatch
	}
	if next.Delete {
		delete(s.values, key)
		return OutcomeOK
	}
	s.write(key, next.Value, next.TTL, now)
	return OutcomeOK
}

func (s *Store) write(key string, value json.RawMessage, ttl time.Duration, now time.Time) {
	if s.values == nil {
		s.values = make(map[string]Record)
	}
	s.revision++
	record := Record{Value: append(json.RawMessage(nil), value...), Version: s.revision, TTL: ttl}
	if ttl > 0 {
		record.Deadline = now.Add(ttl)
	}
	s.values[key] = record
}

// ExpiredVersion нужен только лидеру для подготовки реплицируемой команды.
func (s *Store) ExpiredVersion(key string, now time.Time) uint64 {
	record, present := s.values[key]
	if present && record.TTL > 0 && !now.Before(record.Deadline) {
		return record.Version
	}
	return 0
}

// DeleteVersion защищает новую запись от запоздалого решения об истечении.
func (s *Store) DeleteVersion(key string, version uint64) (Record, bool) {
	record, present := s.Inspect(key)
	if !present || version == 0 {
		return Record{}, false
	}
	outcome := s.CompareAndSwap(key, Condition{Exists: true, Value: record.Value, Version: version}, Mutation{Delete: true}, time.Time{})
	return record, outcome == OutcomeOK
}

// RebaseTTLs консервативно восстанавливает полный TTL после барьера нового
// лидера. Версии не меняются: это локальная мера защиты выданных аренд.
func (s *Store) RebaseTTLs(now time.Time) {
	for key, record := range s.values {
		if record.TTL > 0 {
			record.Deadline = now.Add(record.TTL)
			s.values[key] = record
		}
	}
}
