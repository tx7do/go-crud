package filter

import (
	"testing"

	bsonV2 "go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/protobuf/types/known/structpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

func TestStructuredFilter_NilBuilderAndJsonValue(t *testing.T) {
	sf := NewStructuredFilter()
	expr := &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			{
				Field:      "meta.name",
				Op:         paginationV1.Operator_EQ,
				ValueOneof: &paginationV1.FilterCondition_JsonValue{JsonValue: structpb.NewStringValue("alice")},
			},
		},
	}

	qb, err := sf.BuildSelectors(nil, expr)
	if err != nil {
		t.Fatalf("BuildSelectors err: %v", err)
	}
	fAny, _, err := qb.BuildFind()
	if err != nil {
		t.Fatalf("BuildFind err: %v", err)
	}
	f := fAny.(bsonV2.M)
	if f["meta.name"] != "alice" {
		t.Fatalf("expected meta.name=alice from JsonValue, got %#v", f)
	}
}

func TestStructuredFilter_EmptyInUsesExprDocument(t *testing.T) {
	sf := NewStructuredFilter()
	expr := &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			{
				Field:      "id",
				Op:         paginationV1.Operator_IN,
				ValueOneof: &paginationV1.FilterCondition_Value{Value: "[]"},
			},
		},
	}
	qb, err := sf.BuildSelectors(nil, expr)
	if err != nil {
		t.Fatalf("BuildSelectors err: %v", err)
	}
	fAny, _, err := qb.BuildFind()
	if err != nil {
		t.Fatalf("BuildFind err: %v", err)
	}
	f := fAny.(bsonV2.M)
	// 回归测试：$expr 的值必须是文档 bsonV2.M，而非数组 bsonV2.A
	exprDoc, ok := f["$expr"].(bsonV2.M)
	if !ok {
		t.Fatalf("expected $expr to be bsonV2.M, got %T (%#v)", f["$expr"], f["$expr"])
	}
	if _, ok := exprDoc["$eq"]; !ok {
		t.Fatalf("expected $eq inside $expr, got %#v", exprDoc)
	}
}

func TestStructuredFilter_CommonOperators(t *testing.T) {
	sf := NewStructuredFilter()
	cases := []*paginationV1.FilterCondition{
		{Field: "a", Op: paginationV1.Operator_NEQ, ValueOneof: &paginationV1.FilterCondition_Value{Value: "1"}},
		{Field: "b", Op: paginationV1.Operator_NIN, ValueOneof: &paginationV1.FilterCondition_Value{Value: `["x","y"]`}},
		{Field: "c", Op: paginationV1.Operator_NIN, ValueOneof: &paginationV1.FilterCondition_Value{Value: "[]"}},
		{Field: "d", Op: paginationV1.Operator_BETWEEN, Values: []string{"1", "10"}},
		{Field: "e", Op: paginationV1.Operator_IS_NULL},
		{Field: "f", Op: paginationV1.Operator_IS_NOT_NULL},
		{Field: "g", Op: paginationV1.Operator_CONTAINS, ValueOneof: &paginationV1.FilterCondition_Value{Value: "a.*b"}},
		{Field: "h", Op: paginationV1.Operator_ICONTAINS, ValueOneof: &paginationV1.FilterCondition_Value{Value: "foo"}},
		{Field: "i", Op: paginationV1.Operator_STARTS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "pre"}},
		{Field: "j", Op: paginationV1.Operator_ISTARTS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "pre"}},
		{Field: "k", Op: paginationV1.Operator_ENDS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "suf"}},
		{Field: "l", Op: paginationV1.Operator_IENDS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "suf"}},
		{Field: "m", Op: paginationV1.Operator_EXACT, ValueOneof: &paginationV1.FilterCondition_Value{Value: "ex"}},
		{Field: "n", Op: paginationV1.Operator_IEXACT, ValueOneof: &paginationV1.FilterCondition_Value{Value: "ex"}},
		{Field: "o", Op: paginationV1.Operator_REGEXP, ValueOneof: &paginationV1.FilterCondition_Value{Value: "^a"}},
		{Field: "p", Op: paginationV1.Operator_IREGEXP, ValueOneof: &paginationV1.FilterCondition_Value{Value: "^a"}},
		{Field: "q", Op: paginationV1.Operator_SEARCH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "kw"}},
		{Field: "r", Op: paginationV1.Operator_GTE, ValueOneof: &paginationV1.FilterCondition_Value{Value: "2"}},
		{Field: "s", Op: paginationV1.Operator_GT, ValueOneof: &paginationV1.FilterCondition_Value{Value: "2"}},
		{Field: "t", Op: paginationV1.Operator_LTE, ValueOneof: &paginationV1.FilterCondition_Value{Value: "5"}},
		{Field: "u", Op: paginationV1.Operator_LT, ValueOneof: &paginationV1.FilterCondition_Value{Value: "5"}},
	}
	for _, cond := range cases {
		if _, err := sf.BuildSelectors(nil, &paginationV1.FilterExpr{
			Type:       paginationV1.ExprType_AND,
			Conditions: []*paginationV1.FilterCondition{cond},
		}); err != nil {
			t.Fatalf("op %v failed: %v", cond.Op, err)
		}
	}
}
