package filter

import (
	"testing"

	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
)

func strPtr(s string) *string { return &s }

func TestEscapeSQLString(t *testing.T) {
	assert.Equal(t, `a''b\\c`, escapeSQLString(`a'b\c`))
}

func TestProcessor_AllOperators(t *testing.T) {
	poc := NewProcessor()
	ops := []struct {
		op     paginationV1.Operator
		field  string
		value  string
		values []string
	}{
		{paginationV1.Operator_EQ, "name", "alice", nil},
		{paginationV1.Operator_NEQ, "name", "bob", nil},
		{paginationV1.Operator_IN, "status", "", []string{"a", "b"}},
		{paginationV1.Operator_IN, "status", `["a","b"]`, nil},
		{paginationV1.Operator_NIN, "status", "", []string{"c", "d"}},
		{paginationV1.Operator_NIN, "status", `["c","d"]`, nil},
		{paginationV1.Operator_GTE, "age", "18", nil},
		{paginationV1.Operator_GT, "age", "18", nil},
		{paginationV1.Operator_LTE, "age", "65", nil},
		{paginationV1.Operator_LT, "age", "65", nil},
		{paginationV1.Operator_BETWEEN, "age", "", []string{"18", "65"}},
		{paginationV1.Operator_IS_NULL, "deleted_at", "", nil},
		{paginationV1.Operator_IS_NOT_NULL, "deleted_at", "", nil},
		{paginationV1.Operator_CONTAINS, "name", "ali", nil},
		{paginationV1.Operator_ICONTAINS, "name", "ali", nil},
		{paginationV1.Operator_STARTS_WITH, "name", "a", nil},
		{paginationV1.Operator_ISTARTS_WITH, "name", "a", nil},
		{paginationV1.Operator_ENDS_WITH, "name", "e", nil},
		{paginationV1.Operator_IENDS_WITH, "name", "e", nil},
		{paginationV1.Operator_EXACT, "name", "alice", nil},
		{paginationV1.Operator_IEXACT, "name", "alice", nil},
		{paginationV1.Operator_REGEXP, "name", "^a", nil},
		{paginationV1.Operator_IREGEXP, "name", "^a", nil},
		{paginationV1.Operator_SEARCH, "name", "alice", nil},
	}

	for _, d := range []string{dialect.Postgres, dialect.MySQL} {
		for _, tc := range ops {
			s := sql.Dialect(d).Select("*").From(sql.Table("items"))
			p := sql.P()
			got := poc.Process(s, p, tc.op, tc.field, tc.value, tc.values)
			assert.NotNil(t, got, "dialect=%s op=%s", d, tc.op)
		}
	}

	// empty field skipped
	s := sql.Dialect(dialect.Postgres).Select("*").From(sql.Table("items"))
	p := sql.P()
	assert.Equal(t, p, poc.Process(s, p, paginationV1.Operator_EQ, "", "x", nil))
}

func TestProcessor_DatePartAndJsonb(t *testing.T) {
	poc := NewProcessor()
	for _, d := range []string{dialect.Postgres, dialect.MySQL} {
		s := sql.Dialect(d).Select("*").From(sql.Table("items"))
		p := sql.P()
		assert.NotNil(t, poc.DatePart(s, p, "created_at", "2026"))
		assert.NotNil(t, poc.DatePartField(s, "created_at", "MONTH"))
		assert.NotNil(t, poc.Jsonb(s, p, "meta", "val"))
		assert.NotEmpty(t, poc.JsonbFieldExpr(s, "meta", "key"))
		assert.NotNil(t, poc.JsonbField(s, "meta", "key"))
	}
}

func TestStructuredFilter_AllOperators(t *testing.T) {
	sf := NewStructuredFilter()
	conds := []*paginationV1.FilterCondition{
		{Field: "name", Op: paginationV1.Operator_EQ, ValueOneof: &paginationV1.FilterCondition_Value{Value: "alice"}},
		{Field: "name", Op: paginationV1.Operator_NEQ, ValueOneof: &paginationV1.FilterCondition_Value{Value: "bob"}},
		{Field: "status", Op: paginationV1.Operator_IN, ValueOneof: &paginationV1.FilterCondition_Value{Value: `["a","b"]`}},
		{Field: "status", Op: paginationV1.Operator_NIN, ValueOneof: &paginationV1.FilterCondition_Value{Value: `["c","d"]`}},
		{Field: "age", Op: paginationV1.Operator_GTE, ValueOneof: &paginationV1.FilterCondition_Value{Value: "18"}},
		{Field: "age", Op: paginationV1.Operator_GT, ValueOneof: &paginationV1.FilterCondition_Value{Value: "18"}},
		{Field: "age", Op: paginationV1.Operator_LTE, ValueOneof: &paginationV1.FilterCondition_Value{Value: "65"}},
		{Field: "age", Op: paginationV1.Operator_LT, ValueOneof: &paginationV1.FilterCondition_Value{Value: "65"}},
		{Field: "age", Op: paginationV1.Operator_BETWEEN, Values: []string{"18", "65"}},
		{Field: "deleted_at", Op: paginationV1.Operator_IS_NULL},
		{Field: "deleted_at", Op: paginationV1.Operator_IS_NOT_NULL},
		{Field: "name", Op: paginationV1.Operator_CONTAINS, ValueOneof: &paginationV1.FilterCondition_Value{Value: "ali"}},
		{Field: "name", Op: paginationV1.Operator_ICONTAINS, ValueOneof: &paginationV1.FilterCondition_Value{Value: "ali"}},
		{Field: "name", Op: paginationV1.Operator_STARTS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "a"}},
		{Field: "name", Op: paginationV1.Operator_ISTARTS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "a"}},
		{Field: "name", Op: paginationV1.Operator_ENDS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "e"}},
		{Field: "name", Op: paginationV1.Operator_IENDS_WITH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "e"}},
		{Field: "name", Op: paginationV1.Operator_EXACT, ValueOneof: &paginationV1.FilterCondition_Value{Value: "alice"}},
		{Field: "name", Op: paginationV1.Operator_IEXACT, ValueOneof: &paginationV1.FilterCondition_Value{Value: "alice"}},
		{Field: "name", Op: paginationV1.Operator_REGEXP, ValueOneof: &paginationV1.FilterCondition_Value{Value: "^a"}},
		{Field: "name", Op: paginationV1.Operator_IREGEXP, ValueOneof: &paginationV1.FilterCondition_Value{Value: "^a"}},
		{Field: "name", Op: paginationV1.Operator_SEARCH, ValueOneof: &paginationV1.FilterCondition_Value{Value: "alice"}},
	}

	for _, d := range []string{dialect.Postgres, dialect.MySQL} {
		s := sql.Dialect(d).Select("*").From(sql.Table("items"))
		for _, cond := range conds {
			p := sf.Process(s, sql.P(), cond)
			require.NotNil(t, p, "dialect=%s op=%s", d, cond.GetOp())
		}
		// DatePart & Jsonb helpers on StructuredFilter
		dpCond := &paginationV1.FilterCondition{
			Field:      "created_at",
			DatePart:   paginationV1.DatePart_YEAR.Enum(),
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "2026"},
		}
		jbCond := &paginationV1.FilterCondition{
			Field:      "meta",
			JsonPath:   strPtr("key"),
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "val"},
		}
		assert.NotNil(t, sf.DatePart(s, sql.P(), dpCond))
		assert.NotNil(t, sf.DatePartField(s, dpCond))
		assert.NotNil(t, sf.Jsonb(s, sql.P(), jbCond))
		assert.NotEmpty(t, sf.JsonbFieldExpr(s, jbCond))
		assert.NotNil(t, sf.JsonbField(s, jbCond))
	}
}
