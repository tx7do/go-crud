package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/meilisearch/query"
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
	qb := query.NewQueryBuilder()
	_, err := NewStructuredFilter().BuildSelectors(qb, &paginationV1.FilterExpr{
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
		{"eq", cond("status", paginationV1.Operator_EQ, "open"), "status = 'open'"},
		{"exact", cond("status", paginationV1.Operator_EXACT, "Open"), "status = 'Open'"},
		{"iexact", cond("status", paginationV1.Operator_IEXACT, "open"), "status = 'open'"},
		{"neq", cond("status", paginationV1.Operator_NEQ, "draft"), "status != 'draft'"},
		{"in values", cond("tags", paginationV1.Operator_IN, "", "a", "b"), "tags IN ['a', 'b']"},
		{"in value csv", cond("tags", paginationV1.Operator_IN, "a,b"), "tags IN ['a', 'b']"},
		{"nin", cond("tags", paginationV1.Operator_NIN, "c"), "tags NOT IN ['c']"},
		{"gt", cond("price", paginationV1.Operator_GT, "10"), "price > 10"},
		{"gte", cond("price", paginationV1.Operator_GTE, "10"), "price >= 10"},
		{"lt", cond("price", paginationV1.Operator_LT, "99"), "price < 99"},
		{"lte", cond("price", paginationV1.Operator_LTE, "99"), "price <= 99"},
		{"between values", cond("price", paginationV1.Operator_BETWEEN, "", "10", "99"), "price 10 TO 99"},
		{"between value csv", cond("price", paginationV1.Operator_BETWEEN, "10,99"), "price 10 TO 99"},
		{"is null", cond("overview", paginationV1.Operator_IS_NULL, ""), "overview IS NULL"},
		{"is not null", cond("title", paginationV1.Operator_IS_NOT_NULL, ""), "title IS NOT NULL"},
		{"exists", cond("date", paginationV1.Operator_EXISTS, ""), "date EXISTS"},
		// 数值与布尔字面量透传（走数值/布尔比较语义）
		{"numeric passthrough", cond("price", paginationV1.Operator_EQ, "42"), "price = 42"},
		{"bool passthrough", cond("active", paginationV1.Operator_EQ, "true"), "active = true"},
		// 单引号值转义（v1.4+ 反斜杠转义语法），无法注入新表达式
		{"quote escaped", cond("title", paginationV1.Operator_EQ, "o'clock"), "title = 'o\\'clock'"},
		{"injection blocked", cond("title", paginationV1.Operator_EQ, "x' OR status = 'open"), `title = 'x\' OR status = \'open'`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := buildFilter(t, c.cond)
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}
}

func TestEmptyConditionsDropped(t *testing.T) {
	got, err := buildFilter(t,
		cond("", paginationV1.Operator_EQ, "x"),     // 无字段名 → 丢弃
		cond("title", paginationV1.Operator_EQ, ""), // 值 oneof 未设置 → 丢弃
		cond("price", paginationV1.Operator_GT, ""), // 值 oneof 未设置 → 丢弃
	)
	require.NoError(t, err)
	assert.Equal(t, "", got)
}

func TestExplicitEmptyStringIsLiteral(t *testing.T) {
	// 显式设置 ValueOneof 为空串：仍是合法的空串字面量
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
	assert.Equal(t, "title = ''", qb.BuildFilter())
}

func TestEmptyInAlwaysFalseEmptyNinNoop(t *testing.T) {
	got, err := buildFilter(t, cond("tags", paginationV1.Operator_IN, ""))
	require.NoError(t, err)
	assert.Equal(t, "tags IS NULL AND tags IS NOT NULL", got)

	got, err = buildFilter(t, cond("tags", paginationV1.Operator_NIN, ""))
	require.NoError(t, err)
	assert.Equal(t, "", got)
}

func TestUnsupportedOperators(t *testing.T) {
	qb := query.NewQueryBuilder()
	_, err := NewStructuredFilter().BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			cond("title", paginationV1.Operator_LIKE, "%x%"),
		},
	})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrUnsupportedOperator)

	// 失败后不产生半成品条件
	assert.Equal(t, "", qb.BuildFilter())
}

func TestUnsupportedOperatorsEnumerated(t *testing.T) {
	ops := []paginationV1.Operator{
		paginationV1.Operator_LIKE,
		paginationV1.Operator_ILIKE,
		paginationV1.Operator_NOT_LIKE,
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

func TestExperimentalSubStringGated(t *testing.T) {
	// 默认关闭：CONTAINS 系返回 ErrUnsupportedOperator
	_, err := buildFilter(t, cond("title", paginationV1.Operator_CONTAINS, "rob"))
	assert.ErrorIs(t, err, ErrUnsupportedOperator)

	// 空值条件先于门控被丢弃（不报错）
	got, err := buildFilter(t, cond("title", paginationV1.Operator_CONTAINS, ""))
	require.NoError(t, err)
	assert.Equal(t, "", got)

	// 开启后发射实验语法
	sf := NewStructuredFilter().WithExperimentalSubString(true)
	qb := query.NewQueryBuilder()
	_, err = sf.BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			cond("title", paginationV1.Operator_CONTAINS, "rob"),
			cond("title", paginationV1.Operator_ISTARTS_WITH, "ro"),
			cond("title", paginationV1.Operator_IENDS_WITH, "ot"),
		},
	})
	require.NoError(t, err)
	assert.Equal(t,
		"title CONTAINS 'rob' AND title STARTS WITH 'ro' AND title ENDS WITH 'ot'",
		qb.BuildFilter())

	// 显式关闭回默认门控行为
	sf = NewStructuredFilter().WithExperimentalSubString(true).WithExperimentalSubString(false)
	_, err = buildFilterWith(t, sf, cond("title", paginationV1.Operator_CONTAINS, "rob"))
	assert.ErrorIs(t, err, ErrUnsupportedOperator)
}

// buildFilterWith 以指定过滤器实例构建（供开关测试复用）。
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

func TestBetweenWithoutBoundsDropped(t *testing.T) {
	// BETWEEN 既无 Values 也无可拆分的 Value → 条件丢弃
	got, err := buildFilter(t, cond("price", paginationV1.Operator_BETWEEN, ""))
	require.NoError(t, err)
	assert.Equal(t, "", got)

	// 只有单端值 → 丢弃
	got, err = buildFilter(t, cond("price", paginationV1.Operator_BETWEEN, "10"))
	require.NoError(t, err)
	assert.Equal(t, "", got)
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
		"tenant_id = 7 AND (status = 'open' OR status = 'pending')",
		qb.BuildFilter())
}

func TestAndGroups(t *testing.T) {
	qb := query.NewQueryBuilder()
	_, err := NewStructuredFilter().BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			cond("tenant_id", paginationV1.Operator_EQ, "7"),
		},
		Groups: []*paginationV1.FilterExpr{
			{
				Type: paginationV1.ExprType_AND,
				Conditions: []*paginationV1.FilterCondition{
					cond("price", paginationV1.Operator_GTE, "10"),
					cond("price", paginationV1.Operator_LTE, "99"),
				},
			},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, "tenant_id = 7 AND price >= 10 AND price <= 99", qb.BuildFilter())
}

func TestNilExprAndNilBuilder(t *testing.T) {
	sf := NewStructuredFilter()

	// nil expr → 原样返回
	qb, err := sf.BuildSelectors(query.NewQueryBuilder(), nil)
	require.NoError(t, err)
	assert.Equal(t, "", qb.BuildFilter())

	// nil builder → 新建
	out, err := sf.BuildSelectors(nil, &paginationV1.FilterExpr{
		Type:       paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{cond("a", paginationV1.Operator_EQ, "1")},
	})
	require.NoError(t, err)
	assert.Equal(t, "a = 1", out.BuildFilter())
}

func TestNilConditionsSkipped(t *testing.T) {
	// AND 列表中的 nil 条件被跳过
	got, err := buildFilter(t, nil, cond("a", paginationV1.Operator_EQ, "1"), nil)
	require.NoError(t, err)
	assert.Equal(t, "a = 1", got)

	// OR 组内全空 → 不产生任何条件
	got, err = buildFilter(t, cond("a", paginationV1.Operator_EQ, "1"), nil)
	require.NoError(t, err)
	assert.Equal(t, "a = 1", got)
}

func TestOrWithGroupsOnly(t *testing.T) {
	// OR 只含子组：每个子组显式括号包裹后并入括号
	//（括号冗余但语义安全：AND 子组与 OR 顶层的优先级边界保持明确）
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
	assert.Equal(t, "((status = 'open') OR (status = 'pending'))", qb.BuildFilter())
}

func TestJsonValueFallback(t *testing.T) {
	// Value 与 JsonValue 均未提供 → 值为空，条件丢弃不报错
	qb := query.NewQueryBuilder()
	_, err := NewStructuredFilter().BuildSelectors(qb, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{{
			Field: "price",
			Op:    paginationV1.Operator_GT,
		}},
	})
	require.NoError(t, err)
	assert.Equal(t, "", qb.BuildFilter())
}
