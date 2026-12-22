// Package lock строит распределённые блокировки поверх примитивов CAS и TTL
// KV-хранилища (глава 9 книги Бёрнса): отсутствие ключа означает, что ресурс
// свободен; значение ключа — токен владельца; TTL — срок аренды. Снятие
// возможно только владельцем: токен выполняет роль версии ресурса.
package lock

import (
	"encoding/json"

	"github.com/Vovadinamik8913/raft/internal/dto"
)

// KeyPrefix отделяет ключи блокировок от пользовательских данных KV.
const KeyPrefix = "lock:"

// Key возвращает ключ хранилища для блокировки с именем name.
func Key(name string) string {
	return KeyPrefix + name
}

// holderValue кодирует токен владельца JSON-строкой.
func holderValue(holder string) json.RawMessage {
	raw, err := json.Marshal(holder)
	if err != nil {
		return json.RawMessage(`""`)
	}
	return raw
}

// AcquireInput: захват — создать ключ с токеном и TTL, если он отсутствует.
func AcquireInput(name, holder string, ttlMS int64) dto.CASInput {
	return dto.CASInput{Key: Key(name), Current: json.RawMessage("null"), Next: holderValue(holder), TTLMS: ttlMS}
}

// RenewInput: аренда — продлить срок, только если токен всё ещё владельца.
func RenewInput(name, holder string, ttlMS int64) dto.CASInput {
	return dto.CASInput{Key: Key(name), Current: holderValue(holder), Next: holderValue(holder), TTLMS: ttlMS}
}

// ReleaseInput: снятие — удалить ключ, только если его держит указанный токен.
func ReleaseInput(name, holder string) dto.CASInput {
	return dto.CASInput{Key: Key(name), Current: holderValue(holder), Next: json.RawMessage("null")}
}

// Holder извлекает токен владельца из значения ключа блокировки.
func Holder(value json.RawMessage) (string, bool) {
	var holder string
	if json.Unmarshal(value, &holder) != nil {
		return "", false
	}
	return holder, true
}
