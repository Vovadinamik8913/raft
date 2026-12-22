package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"
	"unicode/utf8"

	node "github.com/Vovadinamik8913/raft/internal/core"
	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/kv"
	"github.com/gin-gonic/gin"
)

func invalid(c *gin.Context, loc []any, message, kind string) {
	c.JSON(http.StatusUnprocessableEntity, dto.HTTPValidationError{Detail: []dto.ValidationError{{Loc: loc, Msg: message, Type: kind}}})
}

func (ctrl *Controller) PostQuery(c *gin.Context) {
	var fields map[string]json.RawMessage
	if err := decodeRequest(c, &fields); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			requestError(c, err)
			return
		}
		invalid(c, []any{"body"}, "Input should be a JSON object", "model_attributes_type")
		return
	}
	if fields == nil {
		invalid(c, []any{"body"}, "Input should be a JSON object", "model_attributes_type")
		return
	}
	var item dto.HashtablePostInput
	for _, field := range []string{"key", "value"} {
		if _, ok := fields[field]; !ok {
			invalid(c, []any{"body", field}, "Field required", "missing")
			return
		}
	}
	if bytes.Equal(bytes.TrimSpace(fields["key"]), []byte("null")) || json.Unmarshal(fields["key"], &item.Key) != nil {
		invalid(c, []any{"body", "key"}, "Input should be a valid string", "string_type")
		return
	}
	item.Value = fields["value"]
	if !kv.ValidValue(item.Value) {
		invalid(c, []any{"body", "value"}, "Expected a valid JSON value", "value_error")
		return
	}
	ttlMS, ok := parseTTLMS(fields["ttl_ms"])
	if !ok {
		invalid(c, []any{"body", "ttl_ms"}, "ttl_ms must be an integer between 1 and 86400000", "value_error")
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	if err := ctrl.node.Put(ctx, item, ttlMS); err != nil {
		status := http.StatusServiceUnavailable
		body := gin.H{"error": err.Error()}
		if errors.Is(err, node.ErrNotLeader) {
			status = http.StatusConflict
			body["leader_id"] = ctrl.node.Status().LeaderID
		}
		c.JSON(status, body)
		return
	}
	c.JSON(http.StatusOK, item)
}

func (ctrl *Controller) GetQuery(c *gin.Context) {
	key, present := c.GetQuery("key")
	if !present || utf8.RuneCountInString(key) < 1 {
		invalid(c, []any{"query", "key"}, "Key must contain at least one character", "string_too_short")
		return
	}
	item, ok := ctrl.node.Get(key)
	if !ok {
		c.JSON(http.StatusNotFound, gin.H{"error": "key not found"})
		return
	}
	c.JSON(http.StatusOK, item)
}

func (ctrl *Controller) KVLog(c *gin.Context) { c.JSON(http.StatusOK, ctrl.node.KVLog()) }
