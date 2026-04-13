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
