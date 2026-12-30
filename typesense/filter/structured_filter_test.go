package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/typesense/query"
)

func cond(field string, op paginationV1.Operator, value string, values ...string) *paginationV1.FilterCondition {
	c := &paginationV1.FilterCondition{
		Field:  field,
		Op:     op,
		Values: values,
	}
	if value != "" {
		c.ValueOneof = &paginationV1.FilterCondition_Value{Value: value}
	}
	return c
}

func buildFilter(t *testing.T, conds ...*paginationV1.FilterCondition) (string, error) {
	t.Helper()
	return buildFilterWith(t, NewStructuredFilter(), conds...)
}

func buildFilterWith(t *testing.T, sf *StructuredFilter, conds ...*paginationV1.FilterCondition) (string, error) {
	t.Helper()
	qb := query.NewQueryBuilder()
	_, err := sf.BuildSelectors(qb, &paginationV1.FilterExpr{
		Type:       paginationV1.ExprType_AND,
		Conditions: conds,
	})
	if err != nil {
		return "", err
	}
	return qb.BuildFilter(), nil
}

func TestNativeOperators(t *testing.T) {
	cases := []struct {
		name string
		cond *paginationV1.FilterCondition
		want string
	}{
		{"eq", cond("status", paginationV1.Operator_EQ, "open"), "status:=open"},
		{"exact", cond("status", paginationV1.Operator_EXACT, "Open"), "status:=Open"},
		{"iexact", cond("status", paginationV1.Operator_IEXACT, "open"), "status:=open"},
		// 模糊族 → 词级匹配（含空格值反引号包裹）
		{"like", cond("title", paginationV1.Operator_LIKE, "shoe"), "title:shoe"},
		{"contains", cond("title", paginationV1.Operator_CONTAINS, "shoe rack"), "title:`shoe rack`"},
		{"icontains", cond("title", paginationV1.Operator_ICONTAINS, "shoe"), "title:shoe"},
		{"starts_with", cond("name", paginationV1.Operator_STARTS_WITH, "Rob"), "name:=Rob*"},
		{"starts_with star stripped", cond("name", paginationV1.Operator_STARTS_WITH, "Rob*"), "name:=Rob*"},
		{"neq", cond("status", paginationV1.Operator_NEQ, "draft"), "status:!=draft"},
		{"in values", cond("tags", paginationV1.Operator_IN, "", "a", "b"), "tags:=[a, b]"},
		{"in value csv", cond("tags", paginationV1.Operator_IN, "a,b"), "tags:=[a, b]"},
		{"nin", cond("tags", paginationV1.Operator_NIN, "c"), "tags:!=[c]"},
		{"gt", cond("price", paginationV1.Operator_GT, "10"), "price:>10"},
		{"gte", cond("price", paginationV1.Operator_GTE, "10"), "price:>=10"},
		{"lt", cond("price", paginationV1.Operator_LT, "99"), "price:<99"},
		{"lte", cond("price", paginationV1.Operator_LTE, "99"), "price:<=99"},
		{"between values", cond("price", paginationV1.Operator_BETWEEN, "", "10", "99"), "price:[10..99]"},
		{"between value csv", cond("price", paginationV1.Operator_BETWEEN, "10,99"), "price:[10..99]"},
		{"numeric passthrough", cond("price", paginationV1.Operator_EQ, "42"), "price:=42"},
		{"bool passthrough", cond("active", paginationV1.Operator_EQ, "true"), "active:=true"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := buildFilter(t, c.cond)
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}
}

func TestExplicitEmptyStringIsLiteral(t *testing.T) {
	qb := query.NewQueryBuilder()
	_, err := NewStructuredFilter().BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{{
			Field:      "title",
			Op:         paginationV1.Operator_EQ,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: ""},
		}},
	})
	require.NoError(t, err)
	assert.Equal(t, "title:=``", qb.BuildFilter())
}

func TestEmptyConditionsDropped(t *testing.T) {
	got, err := buildFilter(t,
		cond("", paginationV1.Operator_EQ, "x"),     // 无字段名 → 丢弃
		cond("title", paginationV1.Operator_EQ, ""), // 值 oneof 未设置 → 丢弃
		cond("price", paginationV1.Operator_GT, ""), // 值 oneof 未设置 → 丢弃
		nil, // nil 条件 → 跳过
	)
	require.NoError(t, err)
	assert.Equal(t, "", got)
}

func TestEmptyInNinFailClosed(t *testing.T) {
	// 空 IN（恒假）/空 NIN（恒真）在 Typesense 无矛盾表达式可借用 → 明确报错
	_, err := buildFilter(t, cond("tags", paginationV1.Operator_IN, ""))
	assert.ErrorIs(t, err, ErrInvalidFilter)

	_, err = buildFilter(t, cond("tags", paginationV1.Operator_NIN, ""))
	assert.ErrorIs(t, err, ErrInvalidFilter)
}

func TestUnsupportedOperators(t *testing.T) {
	qb := query.NewQueryBuilder()
	_, err := NewStructuredFilter().BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			cond("title", paginationV1.Operator_SEARCH, "hello"),
		},
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrUnsupportedOperator)

	// 失败后不产生半成品条件
	assert.Equal(t, "", qb.BuildFilter())
}

func TestUnsupportedOperatorsEnumerated(t *testing.T) {
	ops := []paginationV1.Operator{
		paginationV1.Operator_IS_NULL,
		paginationV1.Operator_IS_NOT_NULL,
		paginationV1.Operator_EXISTS,
		paginationV1.Operator_ENDS_WITH,
		paginationV1.Operator_IENDS_WITH,
		paginationV1.Operator_REGEXP,
		paginationV1.Operator_IREGEXP,
		paginationV1.Operator_JSON_CONTAINS,
		paginationV1.Operator_ARRAY_CONTAINS,
		paginationV1.Operator_SEARCH,
	}
	for _, op := range ops {
		_, err := buildFilter(t, cond("title", op, "x"))
		assert.ErrorIs(t, err, ErrUnsupportedOperator, "operator %s should be unsupported", op)
	}
}

func TestOrGroups(t *testing.T) {
	qb := query.NewQueryBuilder()
	_, err := NewStructuredFilter().BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			cond("tenant_id", paginationV1.Operator_EQ, "7"),
		},
		Groups: []*paginationV1.FilterExpr{
			{
				Type: paginationV1.ExprType_OR,
				Conditions: []*paginationV1.FilterCondition{
					cond("status", paginationV1.Operator_EQ, "open"),
					cond("status", paginationV1.Operator_EQ, "pending"),
				},
			},
		},
	})
	require.NoError(t, err)
	assert.Equal(t,
		"tenant_id:=7 && (status:=open || status:=pending)",
		qb.BuildFilter())
}

func TestOrWithGroupsOnly(t *testing.T) {
	qb := query.NewQueryBuilder()
	_, err := NewStructuredFilter().BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR,
		Groups: []*paginationV1.FilterExpr{
			{
				Type: paginationV1.ExprType_AND,
				Conditions: []*paginationV1.FilterCondition{
					cond("status", paginationV1.Operator_EQ, "open"),
				},
			},
			{
				Type: paginationV1.ExprType_AND,
				Conditions: []*paginationV1.FilterCondition{
					cond("status", paginationV1.Operator_EQ, "pending"),
				},
			},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "((status:=open) || (status:=pending))", qb.BuildFilter())
}

func TestNilExprAndNilBuilder(t *testing.T) {
	sf := NewStructuredFilter()

	qb, err := sf.BuildSelectors(query.NewQueryBuilder(), nil)
	require.NoError(t, err)
	assert.Equal(t, "", qb.BuildFilter())

	out, err := sf.BuildSelectors(nil, &paginationV1.FilterExpr{
		Type:       paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{cond("a", paginationV1.Operator_EQ, "1")},
	})
	require.NoError(t, err)
	assert.Equal(t, "a:=1", out.BuildFilter())
}
