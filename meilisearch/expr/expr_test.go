package expr

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestQuoteAttr(t *testing.T) {
	cases := []struct {
		name  string
		field string
		want  string
	}{
		{"plain", "status", "status"},
		{"dotted", "rating.users", "rating.users"},
		{"dash", "release-date", `"release-date"`},
		{"space", "release date", `"release date"`},
		{"quote escape", `we"ird`, `"we\"ird"`},
		{"backslash escape", `we\ird`, `"we\\ird"`},
		// 控制字符剥离后成为安全标识符 → 无需引号
		{"control stripped", "na\tme", "name"},
		{"newline stripped", "na\nme", "name"},
		{"empty", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, QuoteAttr(c.field))
		})
	}
}

func TestQuoteString(t *testing.T) {
	// Meilisearch v1.4+ 过滤语法：引号与反斜杠用反斜杠转义
	assert.Equal(t, `'hello'`, QuoteString("hello"))
	assert.Equal(t, `'o\'clock'`, QuoteString("o'clock"))
	assert.Equal(t, `'back\\slash'`, QuoteString(`back\slash`))
	assert.Equal(t, `''`, QuoteString(""))
	// 注入尝试：值内引号被转义，无法拆分表达式
	assert.Equal(t, `'a\' OR b = 1 --'`, QuoteString(`a' OR b = 1 --`))
}

func TestFormatScalar(t *testing.T) {
	assert.Equal(t, "42", FormatScalar("42"))
	assert.Equal(t, "-7", FormatScalar(" -7 "))
	assert.Equal(t, "3.14", FormatScalar("3.14"))
	assert.Equal(t, "true", FormatScalar("true"))
	assert.Equal(t, "false", FormatScalar("false"))
	assert.Equal(t, `'Drama'`, FormatScalar("Drama"))
	assert.Equal(t, `''`, FormatScalar(""))
}

func TestFormatValue(t *testing.T) {
	assert.Equal(t, "42", FormatValue(42))
	assert.Equal(t, "-7", FormatValue(int64(-7)))
	assert.Equal(t, "3.5", FormatValue(3.5))
	assert.Equal(t, "true", FormatValue(true))
	assert.Equal(t, "7", FormatValue(uint8(7)))
	assert.Equal(t, `'txt'`, FormatValue("txt"))
	// time.Time → RFC 3339 字符串字面量
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	assert.Equal(t, `'2026-01-02T03:04:05Z'`, FormatValue(ts))
	// nil / 零值 → 空串字面量（IS NULL 语义请用 IsNull）
	assert.Equal(t, `''`, FormatValue(nil))
	assert.Equal(t, `''`, FormatValue(time.Time{}))
}

func TestFormatValueNumericTypes(t *testing.T) {
	// 全数值类型分支：有符号
	assert.Equal(t, "1", FormatValue(int8(1)))
	assert.Equal(t, "2", FormatValue(int16(2)))
	assert.Equal(t, "3", FormatValue(int32(3)))
	// 无符号
	assert.Equal(t, "4", FormatValue(uint(4)))
	assert.Equal(t, "5", FormatValue(uint16(5)))
	assert.Equal(t, "6", FormatValue(uint32(6)))
	assert.Equal(t, "7", FormatValue(uint64(7)))
	assert.Equal(t, "-8", FormatValue(int64(-8)))
	// 浮点
	assert.Equal(t, "2.5", FormatValue(float32(2.5)))
	assert.Equal(t, "3.25", FormatValue(3.25))
	assert.Equal(t, "0.1", FormatValue(float32(0.1)))
}

func TestConditionBuilders(t *testing.T) {
	assert.Equal(t, "status = 'open'", Equal("status", "open"))
	assert.Equal(t, "status != 1", NotEqual("status", 1))
	assert.Equal(t, "price > 10", GreaterThan("price", 10))
	assert.Equal(t, "price >= 10", GreaterOrEqual("price", 10))
	assert.Equal(t, "price < 99", LessThan("price", 99))
	assert.Equal(t, "price <= 99", LessOrEqual("price", 99))
	assert.Equal(t, "price 10 TO 99", Between("price", 10, 99))
	assert.Equal(t, "tags IN ['a', 'b']", In("tags", []any{"a", "b"}))
	assert.Equal(t, "tags NOT IN ['a']", NotIn("tags", []any{"a"}))
	assert.Equal(t, "date EXISTS", Exists("date"))
	assert.Equal(t, "date NOT EXISTS", NotExists("date"))
	assert.Equal(t, "overview IS NULL", IsNull("overview"))
	assert.Equal(t, "overview IS NOT NULL", IsNotNull("overview"))

	// 特殊字符属性名在条件构造中同样被引号包裹
	assert.Equal(t, `"release-date" > 1`, GreaterThan("release-date", 1))
}

func TestInEmptyIsAlwaysFalse(t *testing.T) {
	// 空 IN → 恒假表达式（与 mongodb 模块语义一致）
	assert.Equal(t, "tags IS NULL AND tags IS NOT NULL", In("tags", nil))
	assert.Equal(t, "tags IS NULL AND tags IS NOT NULL", In("tags", []any{}))
}

func TestNotInEmptyIsNoop(t *testing.T) {
	assert.Equal(t, "", NotIn("tags", nil))
	assert.Equal(t, "", NotIn("tags", []any{}))
}

func TestAndOr(t *testing.T) {
	assert.Equal(t, "a AND b", And("a", "b"))
	assert.Equal(t, "a", And("a", ""))
	assert.Equal(t, "", And("", ""))
	assert.Equal(t, "(a OR b)", Or("a", "b"))
	assert.Equal(t, "", Or("", ""))
	// 空片段被跳过，不打坏表达式结构
	assert.Equal(t, "(a OR b)", Or("a", "", "b"))
	assert.Equal(t, "a AND b AND c", And("a", "b", "c"))
	assert.Equal(t, "(a OR b OR c)", Or("a", "b", "c"))
}

type stringerForTest struct{}

func (stringerForTest) String() string { return "sprint-fallback" }

func TestFormatValueDefaultBranch(t *testing.T) {
	// 非基础类型降级：fmt.Sprint 后按字符串字面量转义
	assert.Equal(t, `'sprint-fallback'`, FormatValue(stringerForTest{}))
	assert.Equal(t, `'{}'`, FormatValue(struct{}{}))
}

func TestFormatScalarWhitespace(t *testing.T) {
	// 前后空白在数值判定时被修剪，字符串字面量保留原值
	assert.Equal(t, "42", FormatScalar("  42  "))
	assert.Equal(t, `'  x  '`, FormatScalar("  x  "))
	// 伪数字（含非法尾随）按字符串处理
	assert.Equal(t, `'42abc'`, FormatScalar("42abc"))
}
