// Package lock строит аренды на версионном CAS и TTL KV-хранилища
// по главе 9 Бёрнса. Отдельный экземпляр KV отделяет аренды от данных API.
// Доступ ко всем методам защищает State.Mu узла Raft.
package lock

import (
	"encoding/json"
	"time"

	"github.com/Vovadinamik8913/raft/internal/kv"
)

const CommandType = "lease"
const (
	Held    = "lease_held"
	Retired = "owner_retired"
	Changed = "lease_changed"
)

type Command struct {
	Type          string        `json:"type"`
	ID            string        `json:"id"`
	Op            string        `json:"op"`
	Key           string        `json:"key"`
	OwnerID       string        `json:"owner_id"`
	TTL           time.Duration `json:"ttl_ns,omitempty"`
	Version       uint64        `json:"version,omitempty"`
	ExpireVersion uint64        `json:"expire_version,omitempty"`
}

type Store struct {
	// values использует тот же примитив CAS, что и публичный /cas, но отдельное
	// пространство ключей. Произвольный /query не может изменить владельца.
	values  kv.Store
	retired map[string]map[string]bool
}

func ownerValue(owner string) json.RawMessage {
	raw, _ := json.Marshal(owner)
	return raw
}

// Prepare фиксирует версию для условного истечения/освобождения. Часы
// локальные монотонные; решение об истечении реплицируется как часть команды.
func (s *Store) Prepare(c Command, now time.Time) Command {
	if record, ok := s.values.Inspect(c.Key); ok {
		if c.Op != "release" || kv.EqualJSON(record.Value, ownerValue(c.OwnerID)) {
			c.Version = record.Version
		}
	}
	c.ExpireVersion = s.values.ExpiredVersion(c.Key, now)
	return c
}

func (s *Store) retire(key, owner string) {
	if s.retired == nil {
		s.retired = make(map[string]map[string]bool)
	}
	if s.retired[key] == nil {
		s.retired[key] = make(map[string]bool)
	}
	s.retired[key][owner] = true
}

func (s *Store) Apply(raw json.RawMessage, now time.Time) *kv.ApplyResult {
	var c Command
	if json.Unmarshal(raw, &c) != nil || c.Type != CommandType || c.ID == "" || c.Key == "" || c.OwnerID == "" ||
		(c.Op != "acquire" && c.Op != "release") || (c.Op == "acquire" && (c.TTL <= 0 || c.TTL > 24*time.Hour)) {
		return nil
	}
	// Истечение — условное удаление именно наблюдавшейся лидером версии.
	if old, expired := s.values.DeleteVersion(c.Key, c.ExpireVersion); expired {
		var owner string
		if json.Unmarshal(old.Value, &owner) == nil {
			s.retire(c.Key, owner)
		}
	}
	result := &kv.ApplyResult{ID: c.ID, Outcome: kv.OutcomeOK}
	if s.retired[c.Key][c.OwnerID] {
		result.Outcome = Retired
		return result
	}
	record, present := s.values.Inspect(c.Key)
	if c.Op == "release" {
		if !present || c.Version == 0 {
			result.Outcome = Retired
			return result
		}
		outcome := s.values.CompareAndSwap(c.Key,
			kv.Condition{Exists: true, Value: ownerValue(c.OwnerID), Version: c.Version}, kv.Mutation{Delete: true}, now)
		if outcome != kv.OutcomeOK {
			result.Outcome = Changed
			return result
		}
		s.retire(c.Key, c.OwnerID)
		return result
	}
	// При отсутствии создаём запись; иначе CAS допускает продление только
	// тем же владельцем. Каждая успешная запись получает новую версию.
	outcome := s.values.CompareAndSwap(c.Key, kv.Condition{Exists: present, Value: ownerValue(c.OwnerID), Version: record.Version},
		kv.Mutation{Value: ownerValue(c.OwnerID), TTL: c.TTL}, now)
	if outcome != kv.OutcomeOK {
		result.Outcome = Held
	}
	return result
}

// Rebase после применения барьера нового лидера повторно отсчитывает полный
// TTL. Это защищает уже выданные аренды от сдвига настенных часов и failover.
func (s *Store) Rebase(now time.Time) {
	s.values.RebaseTTLs(now)
}
