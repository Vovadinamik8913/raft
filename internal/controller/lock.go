package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"time"

	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/kv"
	"github.com/gin-gonic/gin"
)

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
	}{{"key", &input.Key}, {"owner_id", &input.OwnerID}} {
		raw, ok := fields[field.name]
		if !ok {
			invalid(c, []any{"body", field.name}, "Field required", "missing")
			return dto.LockInput{}, false
		}
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) || json.Unmarshal(raw, field.target) != nil {
			invalid(c, []any{"body", field.name}, "Input should be a valid string", "string_type")
			return dto.LockInput{}, false
		}
		if *field.target == "" {
			invalid(c, []any{"body", field.name}, "String should have at least 1 character", "string_too_short")
			return dto.LockInput{}, false
		}
	}
	if requireTTL {
		raw, ok := fields["ttl"]
		if !ok {
			invalid(c, []any{"body", "ttl"}, "Field required", "missing")
			return dto.LockInput{}, false
		}
		if json.Unmarshal(raw, &input.TTL) != nil || math.IsNaN(input.TTL) || math.IsInf(input.TTL, 0) || input.TTL <= 0 || input.TTL > 86400 {
			invalid(c, []any{"body", "ttl"}, "TTL must be a number greater than 0 and at most 86400 seconds", "value_error")
			return dto.LockInput{}, false
		}
	}
	return input, true
}

func (ctrl *Controller) PostLock(c *gin.Context)    { ctrl.lease(c, false) }
func (ctrl *Controller) PostRelease(c *gin.Context) { ctrl.lease(c, true) }

func (ctrl *Controller) lease(c *gin.Context, release bool) {
	input, ok := ctrl.lockRequest(c, !release)
	if !ok || !ctrl.routeClient(c) {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 5*time.Second)
	defer cancel()
	result, index, err := ctrl.node.Lease(ctx, input.Key, input.OwnerID, input.TTL, release)
	if err != nil {
		ctrl.raftError(c, err)
		return
	}
	if result.Outcome != kv.OutcomeOK {
		c.JSON(http.StatusPreconditionFailed, gin.H{"error": result.Outcome})
		return
	}
	c.JSON(http.StatusOK, dto.HashtableWriteOutput{LeaderLogIndex: index})
}
