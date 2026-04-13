package store

import (
	"testing"
	"time"

	"github.com/zc/tri-flow-api-demo/service"
)

func TestJobStore_CreateAndGet(t *testing.T) {
	s := NewJobStore()
	job := s.Create()
	if job.ID == "" {
		t.Fatal("ID empty")
	}
	if job.Status != JobPending {
		t.Fatalf("expected pending, got %s", job.Status)
	}

	got, ok := s.Get(job.ID)
	if !ok || got.ID != job.ID {
		t.Fatalf("get failed")
	}
}

func TestJobStore_MarkDone(t *testing.T) {
	s := NewJobStore()
	job := s.Create()
	res := &service.Result{QueryID: "q1", Data: "ok", DurationMS: 10}
	s.MarkDone(job.ID, res)

	got, _ := s.Get(job.ID)
	if got.Status != JobDone {
		t.Fatalf("expected done, got %s", got.Status)
	}
	if got.Result == nil || got.Result.QueryID != "q1" {
		t.Fatal("result missing")
	}
	if got.FinishedAt.IsZero() {
		t.Fatal("FinishedAt not set")
	}
}

func TestJobStore_MarkFailed(t *testing.T) {
	s := NewJobStore()
	job := s.Create()
	s.MarkFailed(job.ID, "boom")

	got, _ := s.Get(job.ID)
	if got.Status != JobFailed || got.Error != "boom" {
		t.Fatalf("unexpected: %+v", got)
	}
}

func TestJobStore_GetMissing(t *testing.T) {
	s := NewJobStore()
	_, ok := s.Get("nope")
	if ok {
		t.Fatal("should not exist")
	}
}

func TestJobStore_Concurrent(t *testing.T) {
	s := NewJobStore()
	done := make(chan struct{})
	for i := 0; i < 100; i++ {
		go func() {
			j := s.Create()
			s.MarkDone(j.ID, &service.Result{})
			done <- struct{}{}
		}()
	}
	for i := 0; i < 100; i++ {
		<-done
	}
	_ = time.Now()
}
