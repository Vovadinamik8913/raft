package dto

import "encoding/json"

type AddEntriesRequest struct {
	Entries []json.RawMessage `json:"entries"`
}

type AddEntriesResponse struct {
	Applied     bool           `json:"applied"`
	FirstIndex  int            `json:"first_index"`
	LastIndex   int            `json:"last_index"`
	CommitIndex int            `json:"commit_index"`
	Entries     []LogItem      `json:"entries,omitempty"`
	NextIndex   map[string]int `json:"next_index,omitempty"`
	MatchIndex  map[string]int `json:"match_index,omitempty"`
}

type LogItem struct {
	Index   int             `json:"index"`
	Term    int             `json:"term"`
	Command json.RawMessage `json:"command"`
}

type ShowLogResponse struct {
	Entries     []LogItem `json:"entries"`
	CommitIndex int       `json:"commit_index"`
}
