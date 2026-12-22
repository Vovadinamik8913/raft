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

// PostCAS сравнивает expected и сохраняет new только для существующего ключа.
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
	for _, field := range []string{"key", "expected", "new"} {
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
	input.Expected, input.New = fields["expected"], fields["new"]
	if !kv.ValidValue(input.Expected) || !kv.ValidValue(input.New) {
		invalid(c, []any{"body"}, "Expected a valid JSON value", "value_error")
		return
	}
	if !ctrl.routeClient(c) {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	result, index, err := ctrl.node.CAS(ctx, input.Key, input.Expected, input.New)
	if err != nil {
		ctrl.raftError(c, err)
		return
	}
	if result.Outcome == kv.OutcomeNotFound {
		c.JSON(http.StatusNotFound, gin.H{"error": result.Outcome})
		return
	}
	if result.Outcome == kv.OutcomeMismatch {
		c.JSON(http.StatusPreconditionFailed, gin.H{"error": result.Outcome})
		return
	}
	c.JSON(http.StatusOK, dto.HashtableWriteOutput{LeaderLogIndex: index})
}
