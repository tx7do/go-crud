package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

func TestBuildOpenSearchQuery_ExtraBranches(t *testing.T) {
	poc := NewProcessor()

	assert.Nil(t, poc.BuildOpenSearchQuery(nil))

	expr := &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR,
		Conditions: []*paginationV1.FilterCondition{
			{Field: "status", Op: paginationV1.Operator_EQ, ValueOneof: &paginationV1.FilterCondition_Value{Value: "open"}},
			{Field: "status", Op: paginationV1.Operator_NEQ, ValueOneof: &paginationV1.FilterCondition_Value{Value: "closed"}},
			{Field: "tags", Op: paginationV1.Operator_IN, Values: []string{"a", "b"}},
			{Field: "tags", Op: paginationV1.Operator_NIN, Values: []string{"c"}},
			{Field: "age", Op: paginationV1.Operator_BETWEEN, Values: []string{"18", "65"}},
			{Field: "deleted_at", Op: paginationV1.Operator_IS_NULL},
			{Field: "deleted_at", Op: paginationV1.Operator_IS_NOT_NULL},
			{Field: "name", Op: paginationV1.Operator_STARTS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "ali"}},
			{Field: "name", Op: paginationV1.Operator_ENDS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "ce"}},
			{Field: "name", Op: paginationV1.Operator_REGEXP, ValueOneof: &paginationV1.FilterCondition_Value{Value: "^a.*"}},
			{Field: "title", Op: paginationV1.Operator_SEARCH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "go"}},
		},
	}
	q := poc.BuildOpenSearchQuery(expr)
	assert.NotEmpty(t, q)
}
