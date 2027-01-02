package filter

import (
	"testing"

	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/sql"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Processor：Regex / InsensitiveRegex / Search / DatePart / Jsonb 各方言分支
// ---------------------------------------------------------------------------

func TestProcessor_RegexAndSearch_SqliteAndGremlin(t *testing.T) {
	poc := NewProcessor()

	// Regex：sqlite / gremlin 分支
	for _, d := range []string{dialect.SQLite, dialect.Gremlin} {
		s := sql.Dialect(d).Select("*").From(sql.Table("items"))
		p := poc.Regex(s, sql.P(), "name", "^a")
		require.NotNil(t, p, "dialect=%s", d)
		poc.InsensitiveRegex(s, sql.P(), "name", "^a")
		poc.InsensitiveRegex(s, sql.P(), "name", "(?i)^a") // sqlite 带前缀分支
		poc.Search(s, sql.P(), "name", "alice")            // sqlite → LIKE；gremlin → default LIKE
	}

	// Search：空值直接返回原谓词
	s := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))
	p := sql.P()
	assert.Equal(t, p, poc.Search(s, p, "name", "   "))

	// Search 三种方言的 SQL 形态
	pg := sql.Dialect(dialect.Postgres).Select("*").From(sql.Table("items"))
	pgP := poc.Search(pg, sql.P(), "name", "alice")
	q, args := pg.Select("*").From(sql.Table("items")).Where(pgP).Query()
	assert.Contains(t, q, "to_tsvector")
	assert.NotEmpty(t, args)

	my := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))
	myP := poc.Search(my, sql.P(), "name", "alice")
	q2, _ := my.Where(myP).Query()
	assert.Contains(t, q2, "MATCH(")

	li := sql.Dialect(dialect.SQLite).Select("*").From(sql.Table("items"))
	liP := poc.Search(li, sql.P(), "name", "alice")
	q3, args3 := li.Where(liP).Query()
	assert.Contains(t, q3, "LIKE")
	assert.Equal(t, "%alice%", args3[0])
}

func TestProcessor_DatePart_Branches(t *testing.T) {
	poc := NewProcessor()

	// 非法 datePart：不生成表达式
	s := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))
	p := sql.P()
	assert.Equal(t, p, poc.DatePart(s, p, "NOT_A_DATEPART", "created_at"))
	assert.Empty(t, poc.DatePartField(s, "NOT_A_DATEPART", "created_at"))

	// default 方言分支（gremlin）
	g := sql.Dialect(dialect.Gremlin).Select("*").From(sql.Table("items"))
	assert.NotNil(t, poc.DatePart(g, sql.P(), "year", "created_at"))
	assert.NotEmpty(t, poc.DatePartField(g, "year", "created_at"))
}

func TestProcessor_Jsonb_Branches(t *testing.T) {
	poc := NewProcessor()

	s := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))
	p := sql.P()
	// 空 jsonbField：返回原谓词
	assert.Equal(t, p, poc.Jsonb(s, p, "   ", "meta"))
	// 非法 key：返回原谓词
	assert.Equal(t, p, poc.Jsonb(s, p, "a;drop", "meta"))
	// JsonbFieldExpr 非法 key：空表达式
	assert.NotNil(t, poc.JsonbFieldExpr(s, "a;drop", "meta"))

	// default 方言分支（gremlin）
	g := sql.Dialect(dialect.Gremlin).Select("*").From(sql.Table("items"))
	assert.NotNil(t, poc.Jsonb(g, sql.P(), "key", "meta"))
	assert.NotNil(t, poc.JsonbFieldExpr(g, "key", "meta"))
	assert.NotEmpty(t, poc.JsonbField(g, "key", "meta"))
}

// ---------------------------------------------------------------------------
// StructuredFilter：NotIn/In via Values、Range、Regex、Search、DatePart、Jsonb
// ---------------------------------------------------------------------------

func TestStructuredFilter_InNotIn_ViaValues(t *testing.T) {
	sf := NewStructuredFilter()
	s := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))

	// In：Value 为空但 Values 有值
	inCond := &paginationV1.FilterCondition{
		Field:  "status",
		Op:     paginationV1.Operator_IN,
		Values: []string{"a", "b"},
	}
	p := sf.In(s, sql.P(), inCond)
	require.NotNil(t, p)
	q, args := s.Where(p).Query()
	assert.Contains(t, q, "IN")
	assert.Len(t, args, 2)

	// In：非法 JSON → nil
	badIn := &paginationV1.FilterCondition{
		Field:      "status",
		Op:         paginationV1.Operator_IN,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "{not-json"},
	}
	assert.Nil(t, sf.In(s, sql.P(), badIn))
	assert.Nil(t, sf.In(s, sql.P(), &paginationV1.FilterCondition{Field: "status", Op: paginationV1.Operator_IN}))

	// NotIn：Values 分支（用新的 selector，避免复用 s 累积上一次 WHERE 的参数）
	s2 := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))
	ninCond := &paginationV1.FilterCondition{
		Field:  "status",
		Op:     paginationV1.Operator_NIN,
		Values: []string{"a", "b"},
	}
	p2 := sf.NotIn(s2, sql.P(), ninCond)
	require.NotNil(t, p2)
	q2, args2 := s2.Where(p2).Query()
	assert.Contains(t, q2, "NOT IN")
	assert.Len(t, args2, 2)

	// NotIn：非法 JSON / 全空 → nil
	badNin := &paginationV1.FilterCondition{
		Field:      "status",
		Op:         paginationV1.Operator_NIN,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "{not-json"},
	}
	assert.Nil(t, sf.NotIn(s, sql.P(), badNin))
	assert.Nil(t, sf.NotIn(s, sql.P(), &paginationV1.FilterCondition{Field: "status", Op: paginationV1.Operator_NIN}))
}

func TestStructuredFilter_Range_Branches(t *testing.T) {
	sf := NewStructuredFilter()
	s := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))

	// JSON 数组值 [18, 65]
	rangeJSON := &paginationV1.FilterCondition{
		Field:      "age",
		Op:         paginationV1.Operator_BETWEEN,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: `[18,65]`},
	}
	p := sf.Range(s, sql.P(), rangeJSON)
	require.NotNil(t, p)
	q, args := s.Where(p).Query()
	assert.Contains(t, q, ">=")
	assert.Contains(t, q, "<=")
	assert.Len(t, args, 2)

	// JSON 长度不为 2 → nil
	badLen := &paginationV1.FilterCondition{
		Field:      "age",
		Op:         paginationV1.Operator_BETWEEN,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: `[18]`},
	}
	assert.Nil(t, sf.Range(s, sql.P(), badLen))

	// 非法 JSON → nil
	badJSON := &paginationV1.FilterCondition{
		Field:      "age",
		Op:         paginationV1.Operator_BETWEEN,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: `{oops`},
	}
	assert.Nil(t, sf.Range(s, sql.P(), badJSON))

	// Values 双值分支
	vRange := &paginationV1.FilterCondition{
		Field:  "age",
		Op:     paginationV1.Operator_BETWEEN,
		Values: []string{"18", "65"},
	}
	p2 := sf.Range(s, sql.P(), vRange)
	require.NotNil(t, p2)

	// Values 数量不为 2 → nil
	oneValue := &paginationV1.FilterCondition{
		Field:  "age",
		Op:     paginationV1.Operator_BETWEEN,
		Values: []string{"18"},
	}
	assert.Nil(t, sf.Range(s, sql.P(), oneValue))
	assert.Nil(t, sf.Range(s, sql.P(), &paginationV1.FilterCondition{Field: "age", Op: paginationV1.Operator_BETWEEN}))
}

func TestStructuredFilter_RegexAndSearch_SqliteAndGremlin(t *testing.T) {
	sf := NewStructuredFilter()

	for _, d := range []string{dialect.SQLite, dialect.Gremlin} {
		s := sql.Dialect(d).Select("*").From(sql.Table("items"))
		cond := &paginationV1.FilterCondition{
			Field:      "name",
			Op:         paginationV1.Operator_REGEXP,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "^a"},
		}
		assert.NotNil(t, sf.Process(s, sql.P(), cond), "dialect=%s", d)
		condIRE := &paginationV1.FilterCondition{
			Field:      "name",
			Op:         paginationV1.Operator_IREGEXP,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "^a"},
		}
		sf.Process(s, sql.P(), condIRE)
		condIRE2 := &paginationV1.FilterCondition{
			Field:      "name",
			Op:         paginationV1.Operator_IREGEXP,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "(?i)^a"},
		}
		sf.Process(s, sql.P(), condIRE2)
		condSearch := &paginationV1.FilterCondition{
			Field:      "name",
			Op:         paginationV1.Operator_SEARCH,
			ValueOneof: &paginationV1.FilterCondition_Value{Value: "alice"},
		}
		assert.NotNil(t, sf.Process(s, sql.P(), condSearch), "dialect=%s", d)
	}

	// Search 空值短路
	s := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))
	p := sql.P()
	empty := &paginationV1.FilterCondition{
		Field:      "name",
		Op:         paginationV1.Operator_SEARCH,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: "  "},
	}
	assert.Equal(t, p, sf.Search(s, p, empty))
}

func TestStructuredFilter_DatePart_Branches(t *testing.T) {
	sf := NewStructuredFilter()

	// DatePart 缺失：不生成表达式
	s := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))
	p := sql.P()
	noDP := &paginationV1.FilterCondition{Field: "created_at", Op: paginationV1.Operator_EQ}
	assert.Equal(t, p, sf.DatePart(s, p, noDP))
	assert.Empty(t, sf.DatePartField(s, noDP))

	// Postgres / MySQL / default 三种方言
	for _, d := range []string{dialect.Postgres, dialect.MySQL, dialect.Gremlin} {
		dialectS := sql.Dialect(d).Select("*").From(sql.Table("items"))
		cond := &paginationV1.FilterCondition{
			Field:    "created_at",
			DatePart: paginationV1.DatePart_YEAR.Enum(),
		}
		assert.NotNil(t, sf.DatePart(dialectS, sql.P(), cond), "dialect=%s", d)
		assert.NotEmpty(t, sf.DatePartField(dialectS, cond), "dialect=%s", d)
	}
}

func TestStructuredFilter_Jsonb_Branches(t *testing.T) {
	sf := NewStructuredFilter()

	s := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))
	p := sql.P()

	// 空 jsonPath / 非法 jsonPath：返回原谓词
	assert.Equal(t, p, sf.Jsonb(s, p, &paginationV1.FilterCondition{Field: "meta"}))
	assert.Equal(t, p, sf.Jsonb(s, p, &paginationV1.FilterCondition{Field: "meta", JsonPath: strPtr("a;drop")}))
	// JsonbFieldExpr 非法 path：空表达式
	assert.NotNil(t, sf.JsonbFieldExpr(s, &paginationV1.FilterCondition{Field: "meta", JsonPath: strPtr("a;drop")}))
	// JsonbField 非法 path：空串
	assert.Empty(t, sf.JsonbField(s, &paginationV1.FilterCondition{Field: "meta", JsonPath: strPtr("a;drop")}))

	// Postgres / MySQL / default 三种方言
	for _, d := range []string{dialect.Postgres, dialect.MySQL, dialect.Gremlin} {
		dialectS := sql.Dialect(d).Select("*").From(sql.Table("items"))
		cond := &paginationV1.FilterCondition{Field: "meta", JsonPath: strPtr("daily_email")}
		assert.NotNil(t, sf.Jsonb(dialectS, sql.P(), cond), "dialect=%s", d)
		assert.NotNil(t, sf.JsonbFieldExpr(dialectS, cond), "dialect=%s", d)
		assert.NotEmpty(t, sf.JsonbField(dialectS, cond), "dialect=%s", d)
	}

	// MySQL 的 JSON_EXTRACT 形态
	my := sql.Dialect(dialect.MySQL).Select("*").From(sql.Table("items"))
	cond := &paginationV1.FilterCondition{Field: "meta", JsonPath: strPtr("daily_email")}
	expr := sf.Jsonb(my, sql.P(), cond)
	q, _ := my.Where(expr).Query()
	assert.Contains(t, q, "JSON_EXTRACT")
}
