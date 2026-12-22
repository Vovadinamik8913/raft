package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/lock"
	"github.com/gin-gonic/gin"
)

// lockRequest разбирает тело запроса блокировки: name, holder и, при
// requireTTL, обязательный ttl_ms (целое 1..86400000).
func (ctrl *Controller) lockRequest(c *gin.Context, requireTTL bool) (dto.LockInput, bool) {
	var fields map[string]json.RawMessage
	if err := decodeRequest(c, &fields); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			requestError(c, err)
			return dto.LockInput{}, false
		}
		invalid(c, []any{"body"}, "Input should be a JSON object", "model_attributes_type")
		return dto.LockInput{}, false
	}
	if fields == nil {
		invalid(c, []any{"body"}, "Input should be a JSON object", "model_attributes_type")
		return dto.LockInput{}, false
	}
	var input dto.LockInput
	for _, field := range []struct {
		name   string
		target *string
	}{{"name", &input.Name}, {"holder", &input.Holder}} {
		if _, ok := fields[field.name]; !ok {
			invalid(c, []any{"body", field.name}, "Field required", "missing")
			return dto.LockInput{}, false
		}
		if bytes.Equal(bytes.TrimSpace(fields[field.name]), []byte("null")) ||
			json.Unmarshal(fields[field.name], field.target) != nil {
			invalid(c, []any{"body", field.name}, "Input should be a valid string", "string_type")
			return dto.LockInput{}, false
		}
		if *field.target == "" {
			invalid(c, []any{"body", field.name}, "String should have at least 1 character", "string_too_short")
			return dto.LockInput{}, false
		}
	}
	if !requireTTL {
		return input, true
	}
	raw, present := fields["ttl_ms"]
	if !present || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		invalid(c, []any{"body", "ttl_ms"}, "Field required", "missing")
		return dto.LockInput{}, false
	}
	ttlMS, ok := parseTTLMS(raw)
	if !ok {
		invalid(c, []any{"body", "ttl_ms"}, "ttl_ms must be an integer between 1 and 86400000", "value_error")
		return dto.LockInput{}, false
	}
	input.TTLMS = ttlMS
	return input, true
}

// currentHolder возвращает указатель на токен текущего владельца или nil,
// если ключ блокировки отсутствует.
func currentHolder(current json.RawMessage) *string {
	holder, ok := lock.Holder(current)
	if !ok {
		return nil
	}
	return &holder
}

// PostLock пытается захватить блокировку (try-lock): отвечает 200 при успехе
// и 409 с текущим владельцем, если она занята.
func (ctrl *Controller) PostLock(c *gin.Context) {
	input, ok := ctrl.lockRequest(c, true)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	result, err := ctrl.node.CASInput(ctx, lock.AcquireInput(input.Name, input.Holder, input.TTLMS))
	if err != nil {
		ctrl.raftError(c, err)
		return
	}
	output := dto.LockAcquireOutput{Acquired: result.Swapped, Name: input.Name}
	if result.Swapped {
		output.Holder = &input.Holder
		output.TTLMS = input.TTLMS
		c.JSON(http.StatusOK, output)
		return
	}
	output.Holder = currentHolder(result.Current)
	c.JSON(http.StatusConflict, output)
}

// PostLockRenew продлевает аренду блокировки на новый TTL для указанного
// владельца.
func (ctrl *Controller) PostLockRenew(c *gin.Context) {
	input, ok := ctrl.lockRequest(c, true)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	result, err := ctrl.node.CASInput(ctx, lock.RenewInput(input.Name, input.Holder, input.TTLMS))
	if err != nil {
		ctrl.raftError(c, err)
		return
	}
	if !result.Swapped {
		c.JSON(http.StatusConflict, dto.LockRenewErrorOutput{
			Error: "lock is held by another holder or expired", Name: input.Name, Holder: currentHolder(result.Current)})
		return
	}
	c.JSON(http.StatusOK, dto.LockRenewOutput{Name: input.Name, Holder: input.Holder, TTLMS: input.TTLMS})
}

// DeleteLock снимает блокировку, только если её держит указанный владелец.
func (ctrl *Controller) DeleteLock(c *gin.Context) {
	input, ok := ctrl.lockRequest(c, false)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	result, err := ctrl.node.CASInput(ctx, lock.ReleaseInput(input.Name, input.Holder))
	if err != nil {
		ctrl.raftError(c, err)
		return
	}
	if !result.Swapped {
		c.JSON(http.StatusConflict, dto.LockReleaseOutput{Released: false, Name: input.Name, Holder: input.Holder})
		return
	}
	c.JSON(http.StatusOK, dto.LockReleaseOutput{Released: result.Swapped, Name: input.Name, Holder: input.Holder})
}

// GetLock показывает текущего владельца: локальная проверка по образцу
// «рабочий узел уточняет владельца на сервере блокировок».
func (ctrl *Controller) GetLock(c *gin.Context) {
	name, present := c.GetQuery("name")
	if !present || utf8.RuneCountInString(name) < 1 {
		invalid(c, []any{"query", "name"}, "Name must contain at least one character", "string_too_short")
		return
	}
	value, expiresAt, ok := ctrl.node.ReadKey(lock.Key(name))
	holder, valid := lock.Holder(value)
	if !ok || !valid {
		c.JSON(http.StatusNotFound, gin.H{"error": "lock is free"})
		return
	}
	c.JSON(http.StatusOK, dto.LockStatusOutput{Name: name, Holder: holder, ExpiresAt: expiresAt})
}
