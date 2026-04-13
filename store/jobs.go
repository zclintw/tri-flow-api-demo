package store

import (
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/zc/tri-flow-api-demo/service"
)

type JobStatus string

const (
	JobPending JobStatus = "pending"
	JobDone    JobStatus = "done"
	JobFailed  JobStatus = "failed"
)

type Job struct {
	mu         sync.Mutex      `json:"-"`
	ID         string          `json:"id"`
	Status     JobStatus       `json:"status"`
	Result     *service.Result `json:"result,omitempty"`
	Error      string          `json:"error,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	FinishedAt *time.Time      `json:"finished_at,omitempty"`
}

type JobStore struct {
	m sync.Map // string -> *Job
}

func NewJobStore() *JobStore {
	return &JobStore{}
}

func (s *JobStore) Create() *Job {
	j := &Job{
		ID:        uuid.NewString(),
		Status:    JobPending,
		CreatedAt: time.Now(),
	}
	s.m.Store(j.ID, j)
	return j
}

func (s *JobStore) Get(id string) (*Job, bool) {
	v, ok := s.m.Load(id)
	if !ok {
		return nil, false
	}
	return v.(*Job), true
}

func (s *JobStore) MarkDone(id string, res *service.Result) {
	if j, ok := s.Get(id); ok {
		now := time.Now()
		j.mu.Lock()
		j.Status = JobDone
		j.Result = res
		j.FinishedAt = &now
		j.mu.Unlock()
	}
}

func (s *JobStore) MarkFailed(id, errMsg string) {
	if j, ok := s.Get(id); ok {
		now := time.Now()
		j.mu.Lock()
		j.Status = JobFailed
		j.Error = errMsg
		j.FinishedAt = &now
		j.mu.Unlock()
	}
}

// Snapshot 回傳 Job 當前狀態的值複本，持鎖確保讀取一致性。
func (j *Job) Snapshot() Job {
	j.mu.Lock()
	defer j.mu.Unlock()
	return Job{
		ID:         j.ID,
		Status:     j.Status,
		Result:     j.Result,
		Error:      j.Error,
		CreatedAt:  j.CreatedAt,
		FinishedAt: j.FinishedAt,
	}
}
