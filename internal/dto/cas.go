package dto

import "encoding/json"

// CASInput — запрос POST /cas: current равен null, если ожидается отсутствие
// ключа; next равен null для удаления ключа.
type CASInput struct {
	Key     string          `json:"key"`
	Current json.RawMessage `json:"current"`
	Next    json.RawMessage `json:"next"`
	TTLMS   int64           `json:"ttl_ms,omitempty"`
}

// CASOutput — результат POST /cas: current — фактическое значение ключа на
// момент применения (null — ключ отсутствует).
type CASOutput struct {
	Key     string          `json:"key"`
	Swapped bool            `json:"swapped"`
	Current json.RawMessage `json:"current"`
}
