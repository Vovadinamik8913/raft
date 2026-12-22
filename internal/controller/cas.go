package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/kv"
	"github.com/gin-gonic/gin"
)

// PostCAS выполняет compare-and-swap: атомарную запись next при совпадении
// current с фактическим значением ключа.
func (ctrl *Controller) PostCAS(c *gin.Context) {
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
	for _, field := range []string{"key", "current", "next"} {
		if _, ok := fields[field]; !ok {
			invalid(c, []any{"body", field}, "Field required", "missing")
			return
		}
	}
	var input dto.CASInput
	if bytes.Equal(bytes.TrimSpace(fields["key"]), []byte("null")) || json.Unmarshal(fields["key"], &input.Key) != nil {
		invalid(c, []any{"body", "key"}, "Input should be a valid string", "string_type")
		return
	}
	if input.Key == "" {
		invalid(c, []any{"body", "key"}, "String should have at least 1 character", "string_too_short")
		return
	}
	input.Current, input.Next = fields["current"], fields["next"]
	if !kv.ValidValue(input.Current) || !kv.ValidValue(input.Next) {
		invalid(c, []any{"body", "current"}, "Expected a valid JSON value", "value_error")
		return
	}
	ttlMS, ok := parseTTLMS(fields["ttl_ms"])
	if !ok {
		invalid(c, []any{"body", "ttl_ms"}, "ttl_ms must be an integer between 1 and 86400000", "value_error")
		return
	}
	input.TTLMS = ttlMS
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	result, err := ctrl.node.CASInput(ctx, input)
	if err != nil {
		ctrl.raftError(c, err)
		return
	}
	c.JSON(http.StatusOK, dto.CASOutput{Key: result.Key, Swapped: result.Swapped, Current: result.Current})
}
