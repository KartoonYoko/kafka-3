package main

import (
	"encoding/json"
	"fmt"
)

type Message struct {
	UserID       string `json:"user_id"`
	Text         string `json:"text"`
	SourceUserID string `json:"source_user_id"`
}

type BlockedUsers struct {
	UserID          string          `json:"user_id"`
	BlockedUsersIDs map[string]bool `json:"blocked_users_ids"`
}

type BannedWords struct {
	BannedWords []string `json:"banned_words"`
}

type JsonCodec[T any] struct{}

func (jc JsonCodec[T]) Encode(value interface{}) ([]byte, error) {
	if user, ok := value.(T); ok {
		return json.Marshal(user)
	}

	return nil, fmt.Errorf("illegal type: %T", value)
}

func (jc JsonCodec[T]) Decode(data []byte) (interface{}, error) {
	var t T
	if err := json.Unmarshal(data, &t); err != nil {
		return nil, err
	}
	return t, nil
}
