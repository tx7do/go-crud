package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/influxdb/query"
)

func TestInfluxdbFilterExtra(t *testing.T) {
	poc := NewProcessor()
	qb := query.NewQueryBuilder("metrics")

	assert.NotNil(t, poc.In(qb, "host", `["a","b"]`, nil))
	assert.NotNil(t, poc.In(qb, "host", "a,b", nil))
	assert.NotNil(t, poc.NotIn(qb, "host", `["c","d"]`, nil))
	assert.NotNil(t, poc.NotIn(qb, "host", "c,d", nil))
	assert.NotNil(t, poc.Range(qb, "cpu", `["0.1","0.9"]`, nil))
	assert.NotNil(t, poc.Range(qb, "cpu", "0.2,0.8", nil))
	assert.NotNil(t, poc.InsensitiveExact(qb, "host", "web01"))
	assert.NotNil(t, poc.InsensitiveRegex(qb, "host", "^web"))
	assert.NotNil(t, poc.Search(qb, "msg", "timeout"))

	// StructuredFilter nil and nested OR
	sf := NewStructuredFilter()
	f, err := sf.BuildSelectors(nil, nil)
	require.NoError(t, err)
	assert.NotNil(t, f)

	expr := &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR,
		Conditions: []*paginationV1.FilterCondition{
			{Field: "host", Op: paginationV1.Operator_EQ, ValueOneof: &paginationV1.FilterCondition_Value{Value: "web01"}},
			{Field: "host", Op: paginationV1.Operator_CONTAINS, ValueOneof: &paginationV1.FilterCondition_Value{Value: "web"}},
		},
	}
	f, err = sf.BuildSelectors(query.NewQueryBuilder("metrics"), expr)
	require.NoError(t, err)
	assert.NotNil(t, f)
}
