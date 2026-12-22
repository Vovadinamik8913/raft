package controller

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	node "github.com/Vovadinamik8913/raft/internal/core"
	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/gin-gonic/gin"
)

type Controller struct {
	node *node.RaftNode
}

const maxRequestBodyBytes = 64 << 20

func New(n *node.RaftNode) *Controller {
	return &Controller{node: n}
}

func (ctrl *Controller) Status(c *gin.Context) {
	c.JSON(http.StatusOK, ctrl.node.Status())
}

func (ctrl *Controller) RequestVote(c *gin.Context) {
	var req dto.RequestVoteRequest
	if err := decodeRequest(c, &req); err != nil {
		requestError(c, err)
		return
	}
	if req.Term < 0 || strings.TrimSpace(req.CandidateID) == "" || req.LastLogIndex < 0 || req.LastLogTerm < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid RequestVote fields"})
		return
	}
	resp, err := ctrl.node.RequestVote(req)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (ctrl *Controller) AppendEntries(c *gin.Context) {
	var req dto.AppendEntriesRequest
	// Размер RPC может превышать клиентский лимит из-за служебных полей
	// и экранирования JSON. Лидер ограничивает размер пакетов отдельно.
	if err := decodeJSON(c.Request.Body, &req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if req.Term < 0 || strings.TrimSpace(req.LeaderID) == "" || req.PrevLogIndex < 0 || req.PrevLogTerm < 0 || req.LeaderCommit < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid AppendEntries fields"})
		return
	}
	for _, entry := range req.Entries {
		if entry.Term < 0 || entry.Term > req.Term || len(entry.Command) == 0 || !json.Valid(entry.Command) || string(entry.Command) == "null" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid log entry"})
			return
		}
	}
	resp, err := ctrl.node.AppendEntries(req)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, resp)
}

func (ctrl *Controller) ShowLog(c *gin.Context) {
	c.JSON(http.StatusOK, ctrl.node.ShowLog())
}

func (ctrl *Controller) AddEntries(c *gin.Context) {
	var req dto.AddEntriesRequest
	if err := decodeRequest(c, &req); err != nil {
		requestError(c, err)
		return
	}
	if len(req.Entries) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "entries must not be empty"})
		return
	}
	for _, entry := range req.Entries {
		if len(entry) == 0 || string(entry) == "null" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "entries must contain non-null JSON values"})
			return
		}
	}
	resp, err := ctrl.node.AddEntries(c.Request.Context(), req.Entries)
	if err != nil {
		body := gin.H{"error": err.Error(), "applied": resp.Applied,
			"first_index": resp.FirstIndex, "last_index": resp.LastIndex, "commit_index": resp.CommitIndex}
		if resp.Entries != nil {
			body["entries"] = resp.Entries
		}
		if resp.NextIndex != nil {
			body["next_index"] = resp.NextIndex
		}
		if resp.MatchIndex != nil {
			body["match_index"] = resp.MatchIndex
		}
		if errors.Is(err, node.ErrNotLeader) {
			body["leader_id"] = ctrl.node.Status().LeaderID
			c.JSON(http.StatusConflict, body)
			return
		}
		c.JSON(http.StatusServiceUnavailable, body)
		return
	}
	c.JSON(http.StatusOK, resp)
}

func decodeRequest(c *gin.Context, target any) error {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxRequestBodyBytes)
	return decodeJSON(c.Request.Body, target)
}

func decodeJSON(body io.Reader, target any) error {
	decoder := json.NewDecoder(body)
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err != nil {
			return err
		}
		return errors.New("expected one JSON object")
	}
	return nil
}

func requestError(c *gin.Context, err error) {
	status := http.StatusBadRequest
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		status = http.StatusRequestEntityTooLarge
	}
	c.JSON(status, gin.H{"error": err.Error()})
}

// routeClient перенаправляет только на известный адрес лидера.
func (ctrl *Controller) routeClient(c *gin.Context) bool {
	leader, target := ctrl.node.ClientRoute()
	if leader {
		return true
	}
	if target != "" {
		c.Header("Location", target+c.Request.URL.RequestURI())
		c.Status(http.StatusTemporaryRedirect)
	} else {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "leader_unknown"})
	}
	return false
}

func (ctrl *Controller) raftError(c *gin.Context, err error) {
	status, code := http.StatusServiceUnavailable, "apply_timeout"
	switch {
	case errors.Is(err, node.ErrNotLeader), errors.Is(err, node.ErrUnavailable):
		// Роль могла измениться после отказа в приёме; исходный запрос не принят.
		_, target := ctrl.node.ClientRoute()
		if target != "" {
			c.Header("Location", target+c.Request.URL.RequestURI())
			c.Status(http.StatusTemporaryRedirect)
			return
		}
		code = "leader_unknown"
	case errors.Is(err, node.ErrLeadershipLost):
		status, code = http.StatusConflict, "entry_lost"
	case errors.Is(err, node.ErrNotReady):
		code = "leader_not_ready"
	}
	c.JSON(status, gin.H{"error": code})
}
