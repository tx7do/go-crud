package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	bsonV2 "go.mongodb.org/mongo-driver/v2/bson"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/mongodb/query"
)

// 本文件补充 StructuredFilter.buildCond 的各算子/取值形态分支，
// 以及 BuildSelectors 对 OR / 嵌套 group / 未知类型的覆盖。
// buildCond 为未导出方法，直接构造 FilterCondition 单测，断言生成的 BSON 文档。

func condOf(field string, op paginationV1.Operator, val string, values ...string) *paginationV1.FilterCondition {
	return &paginationV1.FilterCondition{
		Field:      field,
		Op:         op,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: val},
		Values:     values,
	}
}

// TestBuildCond_Guards 空/非法条件的短路。
func TestBuildCond_Guards(t *testing.T) {
	sf := NewStructuredFilter()

	assert.Nil(t, sf.buildCond(nil))
	assert.Nil(t, sf.buildCond(condOf("  ", paginationV1.Operator_EQ, "v")))
	assert.Nil(t, sf.buildCond(condOf("user.hello world", paginationV1.Operator_EQ, "v")))
}

// TestBuildCond_InNin IN/NIN 的取值形态分支。
func TestBuildCond_InNin(t *testing.T) {
	sf := NewStructuredFilter()

	// IN：非 JSON 逗号串（parseArray 的逗号兜底）
	assert.Equal(t,
		bsonV2.M{"status": bsonV2.M{"$in": []any{"a", "b"}}},
		sf.buildCond(condOf("status", paginationV1.Operator_IN, "a, b")),
	)

	// IN：仅 values（value 为空）
	assert.Equal(t,
		bsonV2.M{"status": bsonV2.M{"$in": []any{"x", "y"}}},
		sf.buildCond(condOf("status", paginationV1.Operator_IN, "", "x", "y")),
	)

	// IN：既无 JSON 也无 values -> 不追加
	assert.Nil(t, sf.buildCond(condOf("status", paginationV1.Operator_IN, "")))

	// NIN：仅 values
	assert.Equal(t,
		bsonV2.M{"status": bsonV2.M{"$nin": []any{"deleted"}}},
		sf.buildCond(condOf("status", paginationV1.Operator_NIN, "", "deleted")),
	)

	// NIN：JSON 空数组 -> 不追加（与 IN 的永假行为不同）
	assert.Nil(t, sf.buildCond(condOf("status", paginationV1.Operator_NIN, "[]")))

	// NIN：逗号串
	assert.Equal(t,
		bsonV2.M{"status": bsonV2.M{"$nin": []any{"a", "b"}}},
		sf.buildCond(condOf("status", paginationV1.Operator_NIN, "a,b")),
	)

	// NIN：既无 JSON 也无 values -> 不追加
	assert.Nil(t, sf.buildCond(condOf("status", paginationV1.Operator_NIN, "")))
}

// TestBuildCond_Between BETWEEN 的取值形态分支。
func TestBuildCond_Between(t *testing.T) {
	sf := NewStructuredFilter()

	// values 两元素
	assert.Equal(t,
		bsonV2.M{"price": bsonV2.M{"$gte": "1", "$lte": "9"}},
		sf.buildCond(condOf("price", paginationV1.Operator_BETWEEN, "", "1", "9")),
	)

	// 逗号串
	assert.Equal(t,
		bsonV2.M{"price": bsonV2.M{"$gte": "10", "$lte": "50"}},
		sf.buildCond(condOf("price", paginationV1.Operator_BETWEEN, "10, 50")),
	)

	// 单值：退化为等值
	assert.Equal(t,
		bsonV2.M{"price": "42"},
		sf.buildCond(condOf("price", paginationV1.Operator_BETWEEN, "42")),
	)

	// JSON 数组长度不为 2 且无 values：退化为等值
	assert.Equal(t,
		bsonV2.M{"price": `["x"]`},
		sf.buildCond(condOf("price", paginationV1.Operator_BETWEEN, `["x"]`)),
	)

	// 全空：不追加
	assert.Nil(t, sf.buildCond(condOf("price", paginationV1.Operator_BETWEEN, "")))
}

// TestBuildCond_EmptyValueGuards 值为空时各算子的短路分支。
func TestBuildCond_EmptyValueGuards(t *testing.T) {
	sf := NewStructuredFilter()
	ops := []paginationV1.Operator{
		paginationV1.Operator_CONTAINS,
		paginationV1.Operator_ICONTAINS,
		paginationV1.Operator_STARTS_WITH,
		paginationV1.Operator_ISTARTS_WITH,
		paginationV1.Operator_ENDS_WITH,
		paginationV1.Operator_IENDS_WITH,
		paginationV1.Operator_REGEXP,
		paginationV1.Operator_IREGEXP,
		paginationV1.Operator_SEARCH,
	}
	for _, op := range ops {
		assert.Nil(t, sf.buildCond(condOf("title", op, "   ")), "op=%v 值为空应返回 nil", op)
	}
}

// TestBuildCond_UnknownOp 未知算子的兜底行为。
func TestBuildCond_UnknownOp(t *testing.T) {
	sf := NewStructuredFilter()

	// 有值：退化为等值
	assert.Equal(t,
		bsonV2.M{"name": "v"},
		sf.buildCond(condOf("name", paginationV1.Operator(9999), "v")),
	)

	// 无值：不追加
	assert.Nil(t, sf.buildCond(condOf("name", paginationV1.Operator(9999), "")))
}

// TestBuildSelectors_OrAndGroups OR / 嵌套 group / 未知类型分支。
func TestBuildSelectors_OrAndGroups(t *testing.T) {
	sf := NewStructuredFilter()
	c1 := condOf("a", paginationV1.Operator_EQ, "1")
	c2 := condOf("b", paginationV1.Operator_EQ, "2")
	groupOf := func(conds ...*paginationV1.FilterCondition) *paginationV1.FilterExpr {
		return &paginationV1.FilterExpr{Type: paginationV1.ExprType_AND, Conditions: conds}
	}

	// OR 单条件：解包为顶层 M
	qb, err := sf.BuildSelectors(query.NewQueryBuilder(), &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR, Conditions: []*paginationV1.FilterCondition{c1},
	})
	require.NoError(t, err)
	assert.Equal(t, bsonV2.M{"a": "1"}, mustFilter(t, qb))

	// OR 单 group：解包 group 内文档
	qb, err = sf.BuildSelectors(query.NewQueryBuilder(), &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_OR, Groups: []*paginationV1.FilterExpr{groupOf(c1)},
	})
	require.NoError(t, err)
	assert.Equal(t, bsonV2.M{"a": "1"}, mustFilter(t, qb))

	// AND 仅一个 group：解包
	qb, err = sf.BuildSelectors(query.NewQueryBuilder(), &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND, Groups: []*paginationV1.FilterExpr{groupOf(c1)},
	})
	require.NoError(t, err)
	assert.Equal(t, bsonV2.M{"a": "1"}, mustFilter(t, qb))

	// AND 条件 + group：$and 两部分
	qb, err = sf.BuildSelectors(query.NewQueryBuilder(), &paginationV1.FilterExpr{
		Type:       paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{c1},
		Groups:     []*paginationV1.FilterExpr{groupOf(c2)},
	})
	require.NoError(t, err)
	assert.Equal(t, bsonV2.M{"$and": bsonV2.A{bsonV2.M{"a": "1"}, bsonV2.M{"b": "2"}}}, mustFilter(t, qb))

	// OR 条件 + group：$or 两部分
	qb, err = sf.BuildSelectors(query.NewQueryBuilder(), &paginationV1.FilterExpr{
		Type:       paginationV1.ExprType_OR,
		Conditions: []*paginationV1.FilterCondition{c1},
		Groups:     []*paginationV1.FilterExpr{groupOf(c2)},
	})
	require.NoError(t, err)
	assert.Equal(t, bsonV2.M{"$or": bsonV2.A{bsonV2.M{"a": "1"}, bsonV2.M{"b": "2"}}}, mustFilter(t, qb))

	// 条件列表含 nil：跳过
	qb, err = sf.BuildSelectors(query.NewQueryBuilder(), &paginationV1.FilterExpr{
		Type:       paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{nil, c1},
	})
	require.NoError(t, err)
	assert.Equal(t, bsonV2.M{"a": "1"}, mustFilter(t, qb))

	// 未知 ExprType：不追加任何过滤
	qb, err = sf.BuildSelectors(query.NewQueryBuilder(), &paginationV1.FilterExpr{
		Type: paginationV1.ExprType(42), Conditions: []*paginationV1.FilterCondition{c1},
	})
	require.NoError(t, err)
	assert.Empty(t, mustFilter(t, qb))
}

// mustFilter 提取 builder 的过滤文档。
func mustFilter(t *testing.T, qb *query.Builder) bsonV2.M {
	t.Helper()
	fAny, _, err := qb.BuildFind()
	require.NoError(t, err)
	m, ok := fAny.(bsonV2.M)
	require.True(t, ok)
	return m
}

// TestProcessor_SimpleOps_InvalidField 简单算子（EQ/NEQ/GT/GTE/LT/LTE/IS_NULL/IS_NOT_NULL）
// 的非法字段名守卫。
func TestProcessor_SimpleOps_InvalidField(t *testing.T) {
	poc := NewProcessor()
	type fn = func(qb *query.Builder, field string, value any) *query.Builder
	fns := []struct {
		name string
		fn   fn
	}{
		{"Equal", poc.Equal},
		{"NotEqual", poc.NotEqual},
		{"GTE", poc.GTE},
		{"GT", poc.GT},
		{"LTE", poc.LTE},
		{"LT", poc.LT},
	}
	for _, item := range fns {
		t.Run(item.name, func(t *testing.T) {
			qb := query.NewQueryBuilder()
			item.fn(qb, "user.hello world", "v")
			assert.Empty(t, mustFilter(t, qb))
		})
	}

	// IsNull / IsNotNull 的非法字段名守卫
	qb := query.NewQueryBuilder()
	poc.IsNull(qb, "user.hello world")
	assert.Empty(t, mustFilter(t, qb))

	qb = query.NewQueryBuilder()
	poc.IsNotNull(qb, "user.hello world")
	assert.Empty(t, mustFilter(t, qb))
}
