package update

import (
	"testing"

	"google.golang.org/protobuf/types/known/structpb"
)

func TestSetJsonNullFieldUpdateBuilder_FiltersUnsafePaths(t *testing.T) {
	msg, err := structpb.NewStruct(map[string]any{"ok": nil})
	if err != nil {
		t.Fatalf("new struct: %v", err)
	}

	// 仅包含非法路径时应返回 nil（不生成 SQL 表达式）
	fn := SetJsonNullFieldUpdateBuilder("meta", msg, []string{"a'b", "c,d", "e}f"})
	if fn != nil {
		t.Fatal("expected nil updater when all nilPaths fail identifier validation")
	}
}
