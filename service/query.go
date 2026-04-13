package service

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

type Result struct {
	QueryID    string `json:"query_id"`
	Data       string `json:"data"`
	DurationMS int64  `json:"duration_ms"`
}

func RunQuery(ctx context.Context, delay time.Duration) (*Result, error) {
	start := time.Now()
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return &Result{
			QueryID:    uuid.NewString(),
			Data:       fmt.Sprintf("result-for-%v", delay),
			DurationMS: time.Since(start).Milliseconds(),
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
