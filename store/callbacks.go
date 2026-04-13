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
	for i, r := range s.records {
		// deep copy maps
		copied := CallbackRecord{
			ReceivedAt: r.ReceivedAt,
		}
		if r.Headers != nil {
			copied.Headers = make(map[string][]string, len(r.Headers))
			for k, v := range r.Headers {
				vals := make([]string, len(v))
				copy(vals, v)
				copied.Headers[k] = vals
			}
		}
		if r.Body != nil {
			copied.Body = make(map[string]any, len(r.Body))
			for k, v := range r.Body {
				copied.Body[k] = v
			}
		}
		out[len(s.records)-1-i] = copied
	}
	return out
}
