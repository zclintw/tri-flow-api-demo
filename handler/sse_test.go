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
	if !strings.Contains(body, "event: progress") {
		t.Fatalf("no progress event: %s", body)
	}
	if !strings.Contains(body, "event: result") {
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
