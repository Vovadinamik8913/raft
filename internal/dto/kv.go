package dto

import "encoding/json"

type HashtablePostInput struct {
	Key   string          `json:"key"`
	Value json.RawMessage `json:"value"`
}

type HashtablePostOutput = HashtablePostInput

type ValidationError struct {
	Loc  []any  `json:"loc"`
	Msg  string `json:"msg"`
	Type string `json:"type"`
}

type HTTPValidationError struct {
	Detail []ValidationError `json:"detail"`
}

type HashtableWriteOutput struct {
	LeaderLogIndex int `json:"leader_log_index"`
}
