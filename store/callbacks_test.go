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
