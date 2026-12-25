package filter

import (
	"testing"

	"google.golang.org/protobuf/types/known/structpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

func TestStructuredFilter_ORUsesShouldAndJsonValue(t *testing.T) {
	sf := NewStructuredFilter()
	expr := &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR,
		Conditions: []*paginationV1.FilterCondition{
			{
				Field:      "status",
				Op:         paginationV1.Operator_EQ,
				ValueOneof: &paginationV1.FilterCondition_Value{Value: "active"},
			},
			{
				Field:      "meta.name",
				Op:         paginationV1.Operator_CONTAINS,
				ValueOneof: &paginationV1.FilterCondition_JsonValue{JsonValue: structpb.NewStringValue("alice")},
			},
		},
	}

	qb, err := sf.BuildSelectors(nil, expr)
	if err != nil {
		t.Fatalf("BuildSelectors err: %v", err)
	}
	q := qb.Build()["query"].(map[string]any)
	boolMap := q["bool"].(map[string]any)
	shoulds := boolMap["should"].([]map[string]any)
	if len(shoulds) != 1 {
		t.Fatalf("expected 1 nested OR bool group, got %d", len(shoulds))
	}
	innerBool := shoulds[0]["bool"].(map[string]any)
	// 回归测试：OR 组必须使用 should + minimum_should_match:1，不能用 must
	if _, hasMust := innerBool["must"]; hasMust {
		t.Fatalf("OR group incorrectly used must: %#v", innerBool)
	}
	innerShould, ok := innerBool["should"].([]map[string]any)
	if !ok || len(innerShould) != 2 {
		t.Fatalf("expected 2 should clauses (including JsonValue), got %#v", innerBool["should"])
	}
	if innerBool["minimum_should_match"] != 1 {
		t.Fatalf("expected minimum_should_match=1, got %#v", innerBool["minimum_should_match"])
	}
}
