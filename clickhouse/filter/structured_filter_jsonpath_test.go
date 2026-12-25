package filter

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/clickhouse/query"
)

func TestStructuredFilter_JsonPathAndJsonValue(t *testing.T) {
	sf := NewStructuredFilter()
	jp := "name"
	qb := query.NewQueryBuilder("events", nil)
	_, err := sf.BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			{
				Field:      "meta",
				JsonPath:   &jp,
				Op:         paginationV1.Operator_EQ,
				ValueOneof: &paginationV1.FilterCondition_JsonValue{JsonValue: structpb.NewStringValue("alice")},
			},
		},
	})
	if err != nil {
		t.Fatalf("BuildSelectors err: %v", err)
	}
	where, args := qb.BuildWhereParam()
	if !strings.Contains(where, "JSONExtractString(meta, 'name') = ?") {
		t.Fatalf("expected JSONExtractString(meta, 'name') = ?, got %q", where)
	}
	if len(args) != 1 || args[0] != "alice" {
		t.Fatalf("unexpected args: %v", args)
	}
}

func TestStructuredFilter_NestedGroupFailClosed(t *testing.T) {
	sf := NewStructuredFilter()
	qb := query.NewQueryBuilder("events", nil)
	_, err := sf.BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Groups: []*paginationV1.FilterExpr{
			{
				Type: paginationV1.ExprType_OR,
				Conditions: []*paginationV1.FilterCondition{
					{
						Field:      "meta.bad'key",
						Op:         paginationV1.Operator_EQ,
						ValueOneof: &paginationV1.FilterCondition_Value{Value: "x"},
					},
				},
			},
		},
	})
	// 回归测试：子组中的非法字段必须报错（fail-closed），不能仅记日志并跳过
	if err == nil {
		t.Fatal("expected error for invalid field inside nested group")
	}
}
