package store

import (
	"sync"
	"time"
)

type CallbackRecord struct {
	ReceivedAt time.Time           `json:"received_at"`
	Headers    map[string][]string `json:"headers"`
	Body       map[string]any      `json:"body"`
}

type CallbackStore struct {
	mu      sync.Mutex
	records []CallbackRecord
}

func NewCallbackStore() *CallbackStore {
	return &CallbackStore{}
}

func (s *CallbackStore) Append(r CallbackRecord) {
	if r.ReceivedAt.IsZero() {
		r.ReceivedAt = time.Now()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, r)
}

func (s *CallbackStore) List() []CallbackRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]CallbackRecord, len(s.records))
	// 最新在前：反向複製
	for i, r := range s.records {
		out[len(s.records)-1-i] = r
	}
	return out
}
