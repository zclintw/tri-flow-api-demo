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
		if body["job_id"] == nil {
			t.Fatal("callback body missing job_id")
		}
		if body["result"] == nil {
			t.Fatal("callback body missing result")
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

func TestAsyncCallback_FTPSchemeRejected(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	js := store.NewJobStore()
	RegisterAsyncCallback(r, js, context.Background())

	req := httptest.NewRequest(http.MethodPost, "/api/async/callback",
		strings.NewReader(`{"delay":"10ms","callback_url":"ftp://example.com"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	if w.Code != 400 {
		t.Fatalf("want 400, got %d", w.Code)
	}
}
