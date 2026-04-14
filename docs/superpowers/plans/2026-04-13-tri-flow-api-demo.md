# Tri-Flow API Demo Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在單一 Go server 實作 sync / async-polling / async-callback / SSE 四種 API 回應模式，並內建 callback sink 做閉環驗證。

**Architecture:** Gin 路由分派到各 handler，共用 `service/query` 模擬查詢邏輯。背景 job 使用根 context 與 `sync.Map` 儲存狀態；callback sink 用 slice + mutex 紀錄收到的請求。所有長時間操作皆用 `context` 控制 timeout。

**Tech Stack:** Go 1.26.2, Gin, `github.com/google/uuid`, standard library (`net/http`, `context`, `sync`, `time`)

---

## File Structure

```
tri-flow-api-demo/
├── main.go                    # server 啟動、路由、graceful shutdown
├── config/
│   └── config.go              # MaxDelay、timeout 等常數
├── service/
│   └── query.go               # 模擬查詢（sleep + 假結果）
├── store/
│   ├── jobs.go                # job 狀態（sync.Map）
│   └── callbacks.go           # callback log（slice + mutex）
├── handler/
│   ├── sync.go                # GET /api/sync
│   ├── async_poll.go          # POST /api/async/jobs, GET /api/async/jobs/:id
│   ├── async_callback.go      # POST /api/async/callback
│   ├── sse.go                 # GET /api/sse
│   └── callback_sink.go       # POST/GET /api/callback-sink
├── go.mod
├── go.sum
└── README.md
```

---

### Task 1: 專案初始化

**Files:**
- Create: `go.mod`
- Create: `.gitignore`

- [ ] **Step 1: 初始化 go module**

Run:
```bash
cd /home/zc/projects/tri-flow-api-demo
go mod init github.com/zc/tri-flow-api-demo
```

Expected: 產生 `go.mod`，內容包含 `module github.com/zc/tri-flow-api-demo` 與 `go 1.26.2`（或類似版本）

- [ ] **Step 2: 安裝相依套件**

Run:
```bash
go get github.com/gin-gonic/gin
go get github.com/google/uuid
```

Expected: `go.mod` 加入兩個 require，`go.sum` 產生

- [ ] **Step 3: 建立 .gitignore**

Create `.gitignore`:
```
/tri-flow-api-demo
*.exe
.env
.idea/
.vscode/
```

- [ ] **Step 4: Commit**

```bash
git init
git add go.mod go.sum .gitignore
git commit -m "chore: init go module and deps"
```

---

### Task 2: config 常數

**Files:**
- Create: `config/config.go`

- [ ] **Step 1: 建立 config.go**

Create `config/config.go`:
```go
package config

import "time"

const (
	MaxDelay           = 60 * time.Second
	MaxJobDuration     = 5 * time.Minute
	CallbackTimeout    = 5 * time.Second
	ServerReadTimeout  = 10 * time.Second
	ServerWriteTimeout = 0 // 0 = 不限，由 handler 用 context 自行管理（避免砍到 SSE）
	ServerIdleTimeout  = 120 * time.Second
	SSEProgressTick    = 1 * time.Second
	DefaultAddr        = ":8080"
)
```

- [ ] **Step 2: 編譯確認**

Run: `go build ./...`
Expected: 無錯誤

- [ ] **Step 3: Commit**

```bash
git add config/
git commit -m "feat(config): add shared constants"
```

---

### Task 3: service/query 模擬查詢

**Files:**
- Create: `service/query.go`
- Test: `service/query_test.go`

- [ ] **Step 1: 撰寫失敗的測試**

Create `service/query_test.go`:
```go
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
```

- [ ] **Step 2: 驗證測試失敗**

Run: `go test ./service/...`
Expected: FAIL（`RunQuery` 未定義）

- [ ] **Step 3: 實作 query.go**

Create `service/query.go`:
```go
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
	select {
	case <-time.After(delay):
		return &Result{
			QueryID:    uuid.NewString(),
			Data:       fmt.Sprintf("result-for-%s", delay),
			DurationMS: time.Since(start).Milliseconds(),
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
```

- [ ] **Step 4: 驗證測試通過**

Run: `go test ./service/... -v`
Expected: 兩個測試都 PASS

- [ ] **Step 5: Commit**

```bash
git add service/
git commit -m "feat(service): add RunQuery with context cancel"
```

---

### Task 4: store/jobs

**Files:**
- Create: `store/jobs.go`
- Test: `store/jobs_test.go`

- [ ] **Step 1: 撰寫失敗的測試**

Create `store/jobs_test.go`:
```go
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
```

- [ ] **Step 2: 驗證測試失敗**

Run: `go test ./store/...`
Expected: FAIL

- [ ] **Step 3: 實作 jobs.go**

Create `store/jobs.go`:
```go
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
	ID         string          `json:"id"`
	Status     JobStatus       `json:"status"`
	Result     *service.Result `json:"result,omitempty"`
	Error      string          `json:"error,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
	FinishedAt time.Time       `json:"finished_at,omitempty"`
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
		j.Status = JobDone
		j.Result = res
		j.FinishedAt = time.Now()
	}
}

func (s *JobStore) MarkFailed(id, errMsg string) {
	if j, ok := s.Get(id); ok {
		j.Status = JobFailed
		j.Error = errMsg
		j.FinishedAt = time.Now()
	}
}
```

- [ ] **Step 4: 驗證測試通過**

Run: `go test ./store/... -v -race`
Expected: 全部 PASS（race 模式也無警告）

- [ ] **Step 5: Commit**

```bash
git add store/jobs.go store/jobs_test.go
git commit -m "feat(store): add in-memory JobStore"
```

---

### Task 5: store/callbacks

**Files:**
- Create: `store/callbacks.go`
- Test: `store/callbacks_test.go`

- [ ] **Step 1: 撰寫失敗的測試**

Create `store/callbacks_test.go`:
```go
package store

import (
	"testing"
)

func TestCallbackStore_AppendAndList(t *testing.T) {
	s := NewCallbackStore()
	s.Append(CallbackRecord{Body: map[string]any{"a": 1}})
	s.Append(CallbackRecord{Body: map[string]any{"b": 2}})

	list := s.List()
	if len(list) != 2 {
		t.Fatalf("want 2, got %d", len(list))
	}
	// 最新在前
	if list[0].Body["b"] != 2 {
		t.Fatalf("newest should be first")
	}
}

func TestCallbackStore_ListReturnsCopy(t *testing.T) {
	s := NewCallbackStore()
	s.Append(CallbackRecord{Body: map[string]any{"a": 1}})
	list := s.List()
	list[0].Body = map[string]any{"hacked": true}

	fresh := s.List()
	if fresh[0].Body["a"] != 1 {
		t.Fatal("internal state mutated via returned slice")
	}
}
```

- [ ] **Step 2: 驗證測試失敗**

Run: `go test ./store/... -run Callback`
Expected: FAIL

- [ ] **Step 3: 實作 callbacks.go**

Create `store/callbacks.go`:
```go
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
```

- [ ] **Step 4: 驗證測試通過**

Run: `go test ./store/... -v -race`
Expected: 全部 PASS

- [ ] **Step 5: Commit**

```bash
git add store/callbacks.go store/callbacks_test.go
git commit -m "feat(store): add CallbackStore"
```

---

### Task 6: handler/sync

**Files:**
- Create: `handler/common.go`
- Create: `handler/sync.go`
- Test: `handler/sync_test.go`

- [ ] **Step 1: 撰寫失敗的測試**

Create `handler/sync_test.go`:
```go
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

func newTestRouter() *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	RegisterSync(r)
	return r
}

func TestSync_ReturnsResult(t *testing.T) {
	r := newTestRouter()
	req := httptest.NewRequest(http.MethodGet, "/api/sync?delay=10ms", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("want 200, got %d", w.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["query_id"] == "" {
		t.Fatal("no query_id")
	}
}

func TestSync_RejectsBadDelay(t *testing.T) {
	r := newTestRouter()
	req := httptest.NewRequest(http.MethodGet, "/api/sync?delay=foo", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("want 400, got %d", w.Code)
	}
}

func TestSync_RejectsTooLongDelay(t *testing.T) {
	r := newTestRouter()
	req := httptest.NewRequest(http.MethodGet, "/api/sync?delay=999s", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("want 400, got %d", w.Code)
	}
}

func TestSync_ClientCancel(t *testing.T) {
	r := newTestRouter()
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/api/sync?delay=5s", nil).WithContext(ctx)
	w := httptest.NewRecorder()

	go func() {
		time.Sleep(30 * time.Millisecond)
		cancel()
	}()
	start := time.Now()
	r.ServeHTTP(w, req)
	if time.Since(start) > time.Second {
		t.Fatalf("did not cancel promptly")
	}
}
```

- [ ] **Step 2: 驗證測試失敗**

Run: `go test ./handler/...`
Expected: FAIL

- [ ] **Step 3: 建立 common.go（共用 delay 解析）**

Create `handler/common.go`:
```go
package handler

import (
	"fmt"
	"time"

	"github.com/zc/tri-flow-api-demo/config"
)

func parseDelay(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, fmt.Errorf("delay is required")
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid delay: %w", err)
	}
	if d < 0 {
		return 0, fmt.Errorf("delay must be >= 0")
	}
	if d > config.MaxDelay {
		return 0, fmt.Errorf("delay exceeds max %s", config.MaxDelay)
	}
	return d, nil
}
```

- [ ] **Step 4: 實作 sync.go**

Create `handler/sync.go`:
```go
package handler

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/service"
)

func RegisterSync(r *gin.Engine) {
	r.GET("/api/sync", handleSync)
}

func handleSync(c *gin.Context) {
	d, err := parseDelay(c.Query("delay"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	res, err := service.RunQuery(c.Request.Context(), d)
	if err != nil {
		c.JSON(http.StatusRequestTimeout, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, res)
}
```

- [ ] **Step 5: 驗證測試通過**

Run: `go test ./handler/... -v`
Expected: 全部 PASS

- [ ] **Step 6: Commit**

```bash
git add handler/common.go handler/sync.go handler/sync_test.go
git commit -m "feat(handler): add sync endpoint"
```

---

### Task 7: handler/async_poll

**Files:**
- Create: `handler/async_poll.go`
- Test: `handler/async_poll_test.go`

- [ ] **Step 1: 撰寫失敗的測試**

Create `handler/async_poll_test.go`:
```go
package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/store"
)

func newPollRouter() (*gin.Engine, *store.JobStore) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	js := store.NewJobStore()
	RegisterAsyncPoll(r, js, context.Background())
	return r, js
}

func TestAsyncPoll_CreateThenPoll(t *testing.T) {
	r, _ := newPollRouter()

	req := httptest.NewRequest(http.MethodPost, "/api/async/jobs", strings.NewReader(`{"delay":"30ms"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("want 202, got %d", w.Code)
	}
	var created map[string]string
	_ = json.Unmarshal(w.Body.Bytes(), &created)
	id := created["job_id"]
	if id == "" {
		t.Fatal("no job_id")
	}

	// 立即查 → pending
	w2 := httptest.NewRecorder()
	r.ServeHTTP(w2, httptest.NewRequest(http.MethodGet, "/api/async/jobs/"+id, nil))
	var status map[string]any
	_ = json.Unmarshal(w2.Body.Bytes(), &status)
	if status["status"] != "pending" {
		t.Fatalf("want pending, got %v", status["status"])
	}

	time.Sleep(100 * time.Millisecond)

	// 再查 → done
	w3 := httptest.NewRecorder()
	r.ServeHTTP(w3, httptest.NewRequest(http.MethodGet, "/api/async/jobs/"+id, nil))
	var done map[string]any
	_ = json.Unmarshal(w3.Body.Bytes(), &done)
	if done["status"] != "done" {
		t.Fatalf("want done, got %v", done["status"])
	}
	if done["result"] == nil {
		t.Fatal("no result")
	}
}

func TestAsyncPoll_NotFound(t *testing.T) {
	r, _ := newPollRouter()
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/async/jobs/nope", nil))
	if w.Code != 404 {
		t.Fatalf("want 404, got %d", w.Code)
	}
}

func TestAsyncPoll_BadDelay(t *testing.T) {
	r, _ := newPollRouter()
	req := httptest.NewRequest(http.MethodPost, "/api/async/jobs", strings.NewReader(`{"delay":"bad"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("want 400, got %d", w.Code)
	}
}
```

- [ ] **Step 2: 驗證測試失敗**

Run: `go test ./handler/... -run AsyncPoll`
Expected: FAIL

- [ ] **Step 3: 實作 async_poll.go**

Create `handler/async_poll.go`:
```go
package handler

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/config"
	"github.com/zc/tri-flow-api-demo/service"
	"github.com/zc/tri-flow-api-demo/store"
)

type createJobRequest struct {
	Delay string `json:"delay"`
}

// rootCtx: server 根 context（來自 main.go signal.NotifyContext）
func RegisterAsyncPoll(r *gin.Engine, js *store.JobStore, rootCtx context.Context) {
	r.POST("/api/async/jobs", func(c *gin.Context) {
		var req createJobRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		d, err := parseDelay(req.Delay)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		job := js.Create()
		go runJob(rootCtx, js, job.ID, d)
		c.JSON(http.StatusAccepted, gin.H{"job_id": job.ID})
	})

	r.GET("/api/async/jobs/:id", func(c *gin.Context) {
		job, ok := js.Get(c.Param("id"))
		if !ok {
			c.JSON(http.StatusNotFound, gin.H{"error": "job not found"})
			return
		}
		c.JSON(http.StatusOK, job)
	})
}

func runJob(rootCtx context.Context, js *store.JobStore, jobID string, d time.Duration) {
	ctx, cancel := context.WithTimeout(rootCtx, config.MaxJobDuration)
	defer cancel()
	res, err := service.RunQuery(ctx, d)
	if err != nil {
		js.MarkFailed(jobID, err.Error())
		return
	}
	js.MarkDone(jobID, res)
}
```

- [ ] **Step 4: 驗證測試通過**

Run: `go test ./handler/... -v`
Expected: 全部 PASS

- [ ] **Step 5: Commit**

```bash
git add handler/async_poll.go handler/async_poll_test.go
git commit -m "feat(handler): add async polling endpoints"
```

---

### Task 8: handler/async_callback

**Files:**
- Create: `handler/async_callback.go`
- Test: `handler/async_callback_test.go`

- [ ] **Step 1: 撰寫失敗的測試**

Create `handler/async_callback_test.go`:
```go
package handler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/store"
)

func TestAsyncCallback_PostsToCallbackURL(t *testing.T) {
	received := make(chan map[string]any, 1)
	var once sync.Once
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &body)
		once.Do(func() { received <- body })
		w.WriteHeader(200)
	}))
	defer sink.Close()

	gin.SetMode(gin.TestMode)
	r := gin.New()
	js := store.NewJobStore()
	RegisterAsyncCallback(r, js, context.Background())

	payload := `{"delay":"20ms","callback_url":"` + sink.URL + `"}`
	req := httptest.NewRequest(http.MethodPost, "/api/async/callback", strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("want 202, got %d", w.Code)
	}

	select {
	case body := <-received:
		if body["query_id"] == "" {
			t.Fatal("callback body missing query_id")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("callback never received")
	}
}

func TestAsyncCallback_BadURL(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	js := store.NewJobStore()
	RegisterAsyncCallback(r, js, context.Background())

	req := httptest.NewRequest(http.MethodPost, "/api/async/callback",
		strings.NewReader(`{"delay":"10ms","callback_url":"not-a-url"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("want 400, got %d", w.Code)
	}
}
```

- [ ] **Step 2: 驗證測試失敗**

Run: `go test ./handler/... -run AsyncCallback`
Expected: FAIL

- [ ] **Step 3: 實作 async_callback.go**

Create `handler/async_callback.go`:
```go
package handler

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/url"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/config"
	"github.com/zc/tri-flow-api-demo/service"
	"github.com/zc/tri-flow-api-demo/store"
)

type callbackJobRequest struct {
	Delay       string `json:"delay"`
	CallbackURL string `json:"callback_url"`
}

func RegisterAsyncCallback(r *gin.Engine, js *store.JobStore, rootCtx context.Context) {
	r.POST("/api/async/callback", func(c *gin.Context) {
		var req callbackJobRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		d, err := parseDelay(req.Delay)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		u, err := url.ParseRequestURI(req.CallbackURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid callback_url"})
			return
		}
		job := js.Create()
		go runCallbackJob(rootCtx, js, job.ID, d, req.CallbackURL)
		c.JSON(http.StatusAccepted, gin.H{"job_id": job.ID})
	})
}

func runCallbackJob(rootCtx context.Context, js *store.JobStore, jobID string, d time.Duration, callbackURL string) {
	ctx, cancel := context.WithTimeout(rootCtx, config.MaxJobDuration)
	defer cancel()
	res, err := service.RunQuery(ctx, d)
	if err != nil {
		js.MarkFailed(jobID, err.Error())
		return
	}
	js.MarkDone(jobID, res)

	body, _ := json.Marshal(res)
	client := &http.Client{Timeout: config.CallbackTimeout}
	postReq, err := http.NewRequestWithContext(rootCtx, http.MethodPost, callbackURL, bytes.NewReader(body))
	if err != nil {
		log.Printf("callback build req failed: %v", err)
		return
	}
	postReq.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(postReq)
	if err != nil {
		log.Printf("callback POST failed: %v", err)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		log.Printf("callback returned %d", resp.StatusCode)
	}
}
```

- [ ] **Step 4: 驗證測試通過**

Run: `go test ./handler/... -v`
Expected: 全部 PASS

- [ ] **Step 5: Commit**

```bash
git add handler/async_callback.go handler/async_callback_test.go
git commit -m "feat(handler): add async callback endpoint"
```

---

### Task 9: handler/sse

**Files:**
- Create: `handler/sse.go`
- Test: `handler/sse_test.go`

- [ ] **Step 1: 撰寫失敗的測試**

Create `handler/sse_test.go`:
```go
package handler

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestSSE_StreamsProgressAndResult(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	RegisterSSE(r)

	req := httptest.NewRequest(http.MethodGet, "/api/sse?delay=2500ms", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("want 200, got %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("bad content-type: %s", ct)
	}
	body := w.Body.String()
	if !strings.Contains(body, "event:progress") {
		t.Fatalf("no progress event: %s", body)
	}
	if !strings.Contains(body, "event:result") {
		t.Fatalf("no result event: %s", body)
	}
}

func TestSSE_BadDelay(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	RegisterSSE(r)
	req := httptest.NewRequest(http.MethodGet, "/api/sse?delay=bad", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("want 400, got %d", w.Code)
	}
}
```

- [ ] **Step 2: 驗證測試失敗**

Run: `go test ./handler/... -run SSE`
Expected: FAIL

- [ ] **Step 3: 實作 sse.go**

Create `handler/sse.go`:
```go
package handler

import (
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/zc/tri-flow-api-demo/config"
	"github.com/zc/tri-flow-api-demo/service"
)

func RegisterSSE(r *gin.Engine) {
	r.GET("/api/sse", handleSSE)
}

func handleSSE(c *gin.Context) {
	d, err := parseDelay(c.Query("delay"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("Connection", "keep-alive")

	start := time.Now()
	ticker := time.NewTicker(config.SSEProgressTick)
	defer ticker.Stop()
	deadline := time.After(d)

	c.Stream(func(w io.Writer) bool {
		select {
		case <-deadline:
			res := &service.Result{
				QueryID:    uuid.NewString(),
				Data:       fmt.Sprintf("result-for-%s", d),
				DurationMS: time.Since(start).Milliseconds(),
			}
			c.SSEvent("result", res)
			return false
		case t := <-ticker.C:
			elapsed := t.Sub(start)
			percent := int(elapsed * 100 / d)
			if percent > 99 {
				percent = 99
			}
			c.SSEvent("progress", gin.H{
				"elapsed_ms": elapsed.Milliseconds(),
				"percent":    percent,
			})
			return true
		case <-c.Request.Context().Done():
			return false
		}
	})
}
```

- [ ] **Step 4: 驗證測試通過**

Run: `go test ./handler/... -v`
Expected: 全部 PASS

- [ ] **Step 5: Commit**

```bash
git add handler/sse.go handler/sse_test.go
git commit -m "feat(handler): add SSE endpoint"
```

---

### Task 10: handler/callback_sink

**Files:**
- Create: `handler/callback_sink.go`
- Test: `handler/callback_sink_test.go`

- [ ] **Step 1: 撰寫失敗的測試**

Create `handler/callback_sink_test.go`:
```go
package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/store"
)

func TestCallbackSink_ReceiveAndList(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	cs := store.NewCallbackStore()
	RegisterCallbackSink(r, cs)

	// POST
	req := httptest.NewRequest(http.MethodPost, "/api/callback-sink",
		strings.NewReader(`{"hello":"world"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("want 200, got %d", w.Code)
	}

	// GET logs
	w2 := httptest.NewRecorder()
	r.ServeHTTP(w2, httptest.NewRequest(http.MethodGet, "/api/callback-sink/logs", nil))
	if w2.Code != 200 {
		t.Fatalf("want 200, got %d", w2.Code)
	}
	var list []map[string]any
	_ = json.Unmarshal(w2.Body.Bytes(), &list)
	if len(list) != 1 {
		t.Fatalf("want 1 record, got %d", len(list))
	}
	body, _ := list[0]["body"].(map[string]any)
	if body["hello"] != "world" {
		t.Fatalf("bad body: %v", list[0]["body"])
	}
}
```

- [ ] **Step 2: 驗證測試失敗**

Run: `go test ./handler/... -run CallbackSink`
Expected: FAIL

- [ ] **Step 3: 實作 callback_sink.go**

Create `handler/callback_sink.go`:
```go
package handler

import (
	"encoding/json"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/store"
)

func RegisterCallbackSink(r *gin.Engine, cs *store.CallbackStore) {
	r.POST("/api/callback-sink", func(c *gin.Context) {
		raw, err := io.ReadAll(c.Request.Body)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
			return
		}
		var body map[string]any
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &body); err != nil {
				body = map[string]any{"_raw": string(raw)}
			}
		}
		cs.Append(store.CallbackRecord{
			Headers: c.Request.Header.Clone(),
			Body:    body,
		})
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})

	r.GET("/api/callback-sink/logs", func(c *gin.Context) {
		c.JSON(http.StatusOK, cs.List())
	})
}
```

- [ ] **Step 4: 驗證測試通過**

Run: `go test ./handler/... -v`
Expected: 全部 PASS

- [ ] **Step 5: Commit**

```bash
git add handler/callback_sink.go handler/callback_sink_test.go
git commit -m "feat(handler): add callback sink"
```

---

### Task 11: main.go 整合 + graceful shutdown

**Files:**
- Create: `main.go`

- [ ] **Step 1: 撰寫 main.go**

Create `main.go`:
```go
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/zc/tri-flow-api-demo/config"
	"github.com/zc/tri-flow-api-demo/handler"
	"github.com/zc/tri-flow-api-demo/store"
)

func main() {
	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	jobs := store.NewJobStore()
	callbacks := store.NewCallbackStore()

	r := gin.Default()
	handler.RegisterSync(r)
	handler.RegisterAsyncPoll(r, jobs, rootCtx)
	handler.RegisterAsyncCallback(r, jobs, rootCtx)
	handler.RegisterSSE(r)
	handler.RegisterCallbackSink(r, callbacks)

	srv := &http.Server{
		Addr:         config.DefaultAddr,
		Handler:      r,
		ReadTimeout:  config.ServerReadTimeout,
		WriteTimeout: config.ServerWriteTimeout,
		IdleTimeout:  config.ServerIdleTimeout,
	}

	go func() {
		log.Printf("listening on %s", srv.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("server error: %v", err)
		}
	}()

	<-rootCtx.Done()
	log.Println("shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("shutdown error: %v", err)
	}
	log.Println("bye")
}
```

- [ ] **Step 2: 編譯 + 啟動 smoke test**

Run:
```bash
go build -o /tmp/tri-flow ./
/tmp/tri-flow &
SERVER_PID=$!
sleep 1
curl -s "http://localhost:8080/api/sync?delay=100ms" | head -c 200
echo
kill $SERVER_PID
wait $SERVER_PID 2>/dev/null
```
Expected: 看到 JSON 含 `query_id`；server 收到 signal 後印 `shutting down...` 並退出

- [ ] **Step 3: Commit**

```bash
git add main.go
git commit -m "feat: wire handlers in main with graceful shutdown"
```

---

### Task 12: README 與手動閉環驗證

**Files:**
- Create: `README.md`

- [ ] **Step 1: 撰寫 README.md**

Create `README.md`:
````markdown
# tri-flow-api-demo

展示同一個 Go server 提供四種 API 回應模式：
- Sync（同步阻塞）
- Async Polling（非同步 + 輪詢）
- Async Callback（非同步 + 回呼）
- SSE（Server-Sent Events 串流）

另附一個 callback sink 可以接收 callback 做閉環驗證。

## 需求
- Go 1.26.2

## 啟動
```bash
go run .
# listening on :8080
```

## API

### 1. Sync — `GET /api/sync?delay=2s`
```bash
curl "http://localhost:8080/api/sync?delay=2s"
```

### 2. Async Polling
```bash
JOB=$(curl -s -XPOST localhost:8080/api/async/jobs \
  -H 'Content-Type: application/json' \
  -d '{"delay":"3s"}' | jq -r .job_id)

curl localhost:8080/api/async/jobs/$JOB    # pending
sleep 4
curl localhost:8080/api/async/jobs/$JOB    # done + result
```

### 3. Async Callback（閉環驗證）
```bash
curl -XPOST localhost:8080/api/async/callback \
  -H 'Content-Type: application/json' \
  -d '{"delay":"2s","callback_url":"http://localhost:8080/api/callback-sink"}'

sleep 3
curl localhost:8080/api/callback-sink/logs | jq
```

### 4. SSE
```bash
curl -N "http://localhost:8080/api/sse?delay=5s"
```

## Timeout 說明

| API | Delay 上限 | Client 斷線 | 背景 timeout |
|---|---|---|---|
| Sync | 60s | 立即中止 | — |
| Async Polling | 60s | 不影響 job | MaxJobDuration 5min |
| Async Callback | 60s | 不影響 job | MaxJobDuration 5min + callback POST 5s |
| SSE | 60s | 立即中止 | — |

## 測試
```bash
go test ./... -race
```
````

- [ ] **Step 2: 完整手動 smoke test（四個 API + 閉環）**

Run:
```bash
go build -o /tmp/tri-flow ./
/tmp/tri-flow &
SERVER_PID=$!
sleep 1

echo "== sync =="
curl -s "http://localhost:8080/api/sync?delay=500ms"
echo

echo "== async polling =="
JOB=$(curl -s -XPOST localhost:8080/api/async/jobs \
  -H 'Content-Type: application/json' -d '{"delay":"500ms"}' \
  | python3 -c 'import sys,json;print(json.load(sys.stdin)["job_id"])')
echo "job=$JOB"
sleep 1
curl -s localhost:8080/api/async/jobs/$JOB
echo

echo "== async callback =="
curl -s -XPOST localhost:8080/api/async/callback \
  -H 'Content-Type: application/json' \
  -d '{"delay":"500ms","callback_url":"http://localhost:8080/api/callback-sink"}'
echo
sleep 1
echo "sink logs:"
curl -s localhost:8080/api/callback-sink/logs
echo

echo "== sse =="
curl -sN --max-time 4 "http://localhost:8080/api/sse?delay=2s"

kill $SERVER_PID
wait $SERVER_PID 2>/dev/null
```

Expected: 四個區塊都輸出非空 JSON / SSE 串流；sink logs 至少含一筆且 body 有 `query_id`

- [ ] **Step 3: 跑完整測試**

Run: `go test ./... -race -v`
Expected: 全部 PASS

- [ ] **Step 4: Commit**

```bash
git add README.md
git commit -m "docs: add README with usage and closed-loop demo"
```

---

## 完成條件

- [ ] `go test ./... -race` 全 PASS
- [ ] `go build ./...` 無錯誤
- [ ] Task 12 的手動 smoke test 四個區塊都成功，callback sink logs 可看到 callback body
- [ ] 所有 task 都已 commit
