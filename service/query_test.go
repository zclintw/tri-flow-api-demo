package service

import (
	"context"
	"testing"
	"time"
)

func TestRunQuery_ReturnsResultAfterDelay(t *testing.T) {
	ctx := context.Background()
	start := time.Now()
	res, err := RunQuery(ctx, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if time.Since(start) < 50*time.Millisecond {
		t.Fatalf("returned too early")
	}
	if res.QueryID == "" {
		t.Fatalf("QueryID empty")
	}
	if res.DurationMS < 50 {
		t.Fatalf("DurationMS too small: %d", res.DurationMS)
	}
	if res.Data != "result-for-50ms" {
		t.Fatalf("unexpected Data: %s", res.Data)
	}
}

func TestRunQuery_CancelsOnContextDone(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	_, err := RunQuery(ctx, 2*time.Second)
	if err == nil {
		t.Fatalf("expected error on cancel")
	}
}
