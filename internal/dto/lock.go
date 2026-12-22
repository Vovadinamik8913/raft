package dto

// LockInput — тело запросов POST /lock, POST /lock/renew, DELETE /lock.
type LockInput struct {
	Name   string `json:"name"`
	Holder string `json:"holder"`
	TTLMS  int64  `json:"ttl_ms,omitempty"`
}

// LockAcquireOutput — ответ POST /lock: holder указывает на токен текущего
// владельца (null — блокировка свободна).
type LockAcquireOutput struct {
	Acquired bool    `json:"acquired"`
	Name     string  `json:"name"`
	Holder   *string `json:"holder"`
	TTLMS    int64   `json:"ttl_ms,omitempty"`
}

// LockRenewOutput — ответ успешного продления POST /lock/renew.
type LockRenewOutput struct {
	Name   string `json:"name"`
	Holder string `json:"holder"`
	TTLMS  int64  `json:"ttl_ms"`
}

// LockRenewErrorOutput — ответ 409 POST /lock/renew: holder указывает на
// токен текущего владельца (null — блокировка свободна).
type LockRenewErrorOutput struct {
	Error  string  `json:"error"`
	Name   string  `json:"name"`
	Holder *string `json:"holder"`
}

// LockReleaseOutput — ответ DELETE /lock.
type LockReleaseOutput struct {
	Released bool   `json:"released"`
	Name     string `json:"name"`
	Holder   string `json:"holder"`
}

// LockStatusOutput — ответ GET /lock: expires_at — unix-мс окончания аренды.
type LockStatusOutput struct {
	Name      string `json:"name"`
	Holder    string `json:"holder"`
	ExpiresAt int64  `json:"expires_at"`
}
