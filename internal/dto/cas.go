package dto

import "encoding/json"

type CASInput struct {
	Key      string          `json:"key"`
	Expected json.RawMessage `json:"expected"`
	New      json.RawMessage `json:"new"`
}
