package filter

import (
	"strings"
	"testing"

	"github.com/glebarez/sqlite"
	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

func TestStructuredFilter_CondExpr_UsesJsonPath(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{DryRun: true})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}

	sf := NewStructuredFilter()
	jp := "name"
	cond := &paginationV1.FilterCondition{
		Field:      "meta",
		JsonPath:   &jp,
		Op:         paginationV1.Operator_CONTAINS,
		ValueOneof: &paginationV1.FilterCondition_JsonValue{JsonValue: structpb.NewStringValue("alice")},
	}

	// 回归测试：QueryStringConverter 产出的 Field+JsonPath 分离结构必须生成 JSON 提取表达式
	expr, args, err := sf.condExpr(db, cond)
	if err != nil {
		t.Fatalf("condExpr err: %v", err)
	}
	if !strings.Contains(expr, "meta ->> 'name'") || !strings.Contains(expr, "LIKE ?") {
		t.Fatalf("expected JSON extract expression, got %q", expr)
	}
	if len(args) != 1 || args[0] != "%alice%" {
		t.Fatalf("unexpected args: %v", args)
	}
}
