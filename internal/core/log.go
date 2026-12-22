package node

import (
	"context"
	"encoding/json"
	"errors"
	"maps"

	"github.com/Vovadinamik8913/raft/internal/dto"
	"github.com/Vovadinamik8913/raft/internal/entity"
)

var ErrNotLeader = errors.New("node is not leader")
var ErrLeadershipLost = errors.New("leadership lost before commit")

func (n *RaftNode) lastLogInfo() (int, int) {
	index := len(n.State.Log)
	if index == 0 {
		return 0, 0
	}
	return index, n.State.Log[index-1].Term
}

func (n *RaftNode) candidateLogCurrent(index, term int) bool {
	lastIndex, lastTerm := n.lastLogInfo()
	return term > lastTerm || (term == lastTerm && index >= lastIndex)
}

func firstIndexOfTerm(log []entity.LogEntry, index, term int) int {
	for index > 1 && log[index-2].Term == term {
		index--
	}
	return index
}

func conflictNextIndex(log []entity.LogEntry, current, conflictIndex, conflictTerm int) int {
	next := current
	if conflictTerm > 0 {
		for i := len(log); i >= 1; i-- {
			term := log[i-1].Term
			if term == conflictTerm {
				next = i + 1
				break
			}
			if term < conflictTerm {
				break
			}
		}
	}
	if next == current && conflictIndex > 0 {
		next = conflictIndex
	}
	return min(current-1, next)
}

func (n *RaftNode) signalChanged() {
	close(n.changed)
	n.changed = make(chan struct{})
}

func (n *RaftNode) advanceCommit() {
	for index := len(n.State.Log); index > n.State.CommitIndex; index-- {
		if n.State.Log[index-1].Term != n.State.CurrentTerm {
			continue
		}
		count := 1
		for _, peer := range n.Peers {
			if n.State.MatchIndex[peer] >= index {
				count++
			}
		}
		if count >= (len(n.Peers)+1)/2+1 {
			n.State.CommitIndex = index
			n.applyCommitted()
			n.signalChanged()
			n.notify()
			return
		}
	}
}

func (n *RaftNode) addEntriesResult(applied bool, first, last, term int) dto.AddEntriesResponse {
	resp := dto.AddEntriesResponse{
		Applied:     applied,
		FirstIndex:  first,
		LastIndex:   last,
		CommitIndex: n.State.CommitIndex,
	}
	if last >= first && len(n.State.Log) >= last &&
		n.State.Log[first-1].Term == term && n.State.Log[last-1].Term == term {
		resp.Entries = make([]dto.LogItem, 0, last-first+1)
		for i := first; i <= last; i++ {
			resp.Entries = append(resp.Entries, dto.LogItem{Index: i, Term: n.State.Log[i-1].Term,
				Command: append([]byte(nil), n.State.Log[i-1].Command...)})
		}
	}
	if len(n.State.NextIndex) > 0 {
		resp.NextIndex = make(map[string]int, len(n.State.NextIndex))
		maps.Copy(resp.NextIndex, n.State.NextIndex)
	}
	if len(n.State.MatchIndex) > 0 {
		resp.MatchIndex = make(map[string]int, len(n.State.MatchIndex))
		maps.Copy(resp.MatchIndex, n.State.MatchIndex)
	}
	return resp
}

func (n *RaftNode) AddEntries(ctx context.Context, commands []json.RawMessage) (dto.AddEntriesResponse, error) {
	n.State.Mu.Lock()
	return n.addEntriesLocked(ctx, commands)
}

// addEntriesLocked принимает State.Mu и освобождает его перед возвратом.
func (n *RaftNode) addEntriesLocked(ctx context.Context, commands []json.RawMessage) (dto.AddEntriesResponse, error) {
	if n.stopped {
		n.State.Mu.Unlock()
		return dto.AddEntriesResponse{}, ErrUnavailable
	}
	if n.State.State != entity.Leader {
		n.State.Mu.Unlock()
		return dto.AddEntriesResponse{}, ErrNotLeader
	}
	if len(commands) == 0 {
		n.State.Mu.Unlock()
		return dto.AddEntriesResponse{}, errors.New("entries must not be empty")
	}
	term := n.State.CurrentTerm
	first := len(n.State.Log) + 1
	for _, command := range commands {
		n.State.Log = append(n.State.Log, entity.LogEntry{Term: term,
			Command: append([]byte(nil), command...)})
	}
	last := len(n.State.Log)
	n.advanceCommit()
	n.notify()
	for {
		if len(n.State.Log) < last || n.State.Log[last-1].Term != term {
			resp := n.addEntriesResult(false, first, last, term)
			n.State.Mu.Unlock()
			return resp, ErrLeadershipLost
		}
		if n.State.CommitIndex >= last {
			resp := n.addEntriesResult(true, first, last, term)
			n.State.Mu.Unlock()
			return resp, nil
		}
		if n.stopped || n.State.State != entity.Leader || n.State.CurrentTerm != term {
			resp := n.addEntriesResult(false, first, last, term)
			n.State.Mu.Unlock()
			return resp, ErrLeadershipLost
		}
		changed := n.changed
		n.State.Mu.Unlock()
		select {
		case <-changed:
		case <-ctx.Done():
			n.State.Mu.Lock()
			if len(n.State.Log) >= last && n.State.Log[last-1].Term == term && n.State.CommitIndex >= last {
				resp := n.addEntriesResult(true, first, last, term)
				n.State.Mu.Unlock()
				return resp, nil
			}
			resp := n.addEntriesResult(false, first, last, term)
			n.State.Mu.Unlock()
			return resp, ctx.Err()
		}
		n.State.Mu.Lock()
	}
}

func (n *RaftNode) ShowLog() dto.ShowLogResponse {
	n.State.Mu.RLock()
	defer n.State.Mu.RUnlock()
	resp := dto.ShowLogResponse{Entries: make([]dto.LogItem, len(n.State.Log)), CommitIndex: n.State.CommitIndex}
	for i, entry := range n.State.Log {
		resp.Entries[i] = dto.LogItem{Index: i + 1, Term: entry.Term,
			Command: append([]byte(nil), entry.Command...)}
	}
	return resp
}
