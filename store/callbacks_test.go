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
	if list[0].ReceivedAt.IsZero() {
		t.Fatal("ReceivedAt should be set automatically")
	}
}

func TestCallbackStore_ListReturnsCopy(t *testing.T) {
	s := NewCallbackStore()
	s.Append(CallbackRecord{Body: map[string]any{"a": 1}})
	list := s.List()
	list[0].Body = map[string]any{"hacked": true}

	// 也驗證修改 map key（淺複製會洩漏）
	list[0].Body["injected"] = "evil"
	fresh2 := s.List()
	if fresh2[0].Body["injected"] != nil {
		t.Fatal("map mutation leaked into store")
	}

	fresh := s.List()
	if fresh[0].Body["a"] != 1 {
		t.Fatal("internal state mutated via returned slice")
	}
}
