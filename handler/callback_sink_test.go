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
