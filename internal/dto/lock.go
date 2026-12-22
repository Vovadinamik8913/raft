package dto

type LockInput struct {
	Key     string  `json:"key"`
	OwnerID string  `json:"owner_id"`
	TTL     float64 `json:"ttl"`
}

type ReleaseInput struct {
	Key     string `json:"key"`
	OwnerID string `json:"owner_id"`
}
