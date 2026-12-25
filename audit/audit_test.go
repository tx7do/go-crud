package audit

import (
	"context"
	"encoding/json"
	"testing"
)

type spyAuditor struct {
	entries []*Entry
	flushed bool
}

func (s *spyAuditor) Record(_ context.Context, entry *Entry) error {
	s.entries = append(s.entries, entry)
	return nil
}

func (s *spyAuditor) Flush(_ context.Context) error {
	s.flushed = true
	return nil
}

func TestFromContext_NilAndMissing(t *testing.T) {
	// nil ctx 不应 panic（回归测试：修复前会 nil pointer dereference）
	//nolint:staticcheck // intentional nil context test
	if a, ok := FromContext(nil); ok || a != nil {
		t.Fatalf("FromContext(nil) = (%v, %v), want (nil, false)", a, ok)
	}

	if a, ok := FromContext(context.Background()); ok || a != nil {
		t.Fatalf("FromContext(empty) = (%v, %v), want (nil, false)", a, ok)
	}

	// 显式注入 nil Auditor 时也应返回 false
	ctxWithNil := WithAuditor(context.Background(), nil)
	if a, ok := FromContext(ctxWithNil); ok || a != nil {
		t.Fatalf("FromContext(nil auditor) = (%v, %v), want (nil, false)", a, ok)
	}
}

func TestWithAuditor_AndMustFromContext(t *testing.T) {
	spy := &spyAuditor{}
	ctx := WithAuditor(context.Background(), spy)

	got, ok := FromContext(ctx)
	if !ok || got != spy {
		t.Fatalf("FromContext(ctx) = (%v, %v), want (%v, true)", got, ok, spy)
	}

	if got := MustFromContext(ctx); got != spy {
		t.Fatalf("MustFromContext(ctx) = %v, want %v", got, spy)
	}

	// nil 与缺失 ctx 返回 noop 实现且不 panic
	//nolint:staticcheck // intentional nil context test
	noopNil := MustFromContext(nil)
	if err := noopNil.Record(context.Background(), &Entry{}); err != nil {
		t.Fatalf("noop.Record failed: %v", err)
	}
	if err := noopNil.Flush(context.Background()); err != nil {
		t.Fatalf("noop.Flush failed: %v", err)
	}

	noopEmpty := MustFromContext(context.Background())
	if err := noopEmpty.Record(context.Background(), &Entry{}); err != nil {
		t.Fatalf("noop.Record failed: %v", err)
	}
}

func TestNoopAuditor(t *testing.T) {
	n := NewNoopAuditor()
	if err := n.Record(context.Background(), &Entry{Action: "test"}); err != nil {
		t.Fatalf("Record returned unexpected error: %v", err)
	}
	if err := n.Flush(context.Background()); err != nil {
		t.Fatalf("Flush returned unexpected error: %v", err)
	}
}

func TestEntry_SetPreAndPostValue(t *testing.T) {
	e := &Entry{
		Operation: OpUpdate,
		Status:    StatusOK,
	}

	if err := e.SetPreValue(map[string]any{"name": "old"}); err != nil {
		t.Fatalf("SetPreValue failed: %v", err)
	}
	if err := e.SetPostValue(map[string]any{"name": "new"}); err != nil {
		t.Fatalf("SetPostValue failed: %v", err)
	}

	var pre, post map[string]any
	if err := json.Unmarshal(e.PreValue, &pre); err != nil {
		t.Fatalf("unmarshal PreValue: %v", err)
	}
	if err := json.Unmarshal(e.PostValue, &post); err != nil {
		t.Fatalf("unmarshal PostValue: %v", err)
	}
	if pre["name"] != "old" || post["name"] != "new" {
		t.Fatalf("unexpected pre/post values: pre=%v post=%v", pre, post)
	}

	// 不可序列化的值（channel）应返回错误
	if err := e.SetPreValue(make(chan int)); err == nil {
		t.Fatal("expected error for unmarshalable PreValue")
	}
	if err := e.SetPostValue(make(chan int)); err == nil {
		t.Fatal("expected error for unmarshalable PostValue")
	}
}
