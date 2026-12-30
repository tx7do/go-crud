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
		{"dash", "release-date", "`release-date`"},
		{"space", "release date", "`release date`"},
		{"backtick stripped", "we`ird", "`weird`"},
		{"control stripped", "na\tme", "name"},
		{"empty", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, QuoteAttr(c.field))
		})
	}
}

func TestQuoteString(t *testing.T) {
	// 纯 token 裸输出
	assert.Equal(t, "hello", QuoteString("hello"))
	assert.Equal(t, "a-b.c_d", QuoteString("a-b.c_d"))
	// 布尔字面量裸输出
	assert.Equal(t, "true", QuoteString("true"))
	// 含空格 → 反引号包裹
	assert.Equal(t, "`Running Shoes`", QuoteString("Running Shoes"))
	// 反引号剥离（无法转义 → 堵死注入面）
	assert.Equal(t, "`a b`", QuoteString("a` b"))
	assert.Equal(t, "``", QuoteString(""))
	// 注入尝试：&& 被反引号包裹为单一字面量，无法拆分表达式
	assert.Equal(t, "`a && b`", QuoteString("a && b"))
	// 保留运算词引号包裹，不改变表达式结构
	assert.Equal(t, "`AND`", QuoteString("AND"))
	assert.Equal(t, "`OR`", QuoteString("OR"))
}

func TestFormatScalar(t *testing.T) {
	assert.Equal(t, "42", FormatScalar("42"))
	assert.Equal(t, "-7", FormatScalar(" -7 "))
	assert.Equal(t, "3.14", FormatScalar("3.14"))
	assert.Equal(t, "true", FormatScalar("true"))
	// 含引号的非裸 token → 反引号包裹（引号剥离不会发生，引号是普通字符）
	assert.Equal(t, "`'quoted'`", FormatScalar("'quoted'"))
	assert.Equal(t, "`a b`", FormatScalar("a b"))
	assert.Equal(t, "``", FormatScalar(""))
}

func TestFormatValue(t *testing.T) {
	assert.Equal(t, "42", FormatValue(42))
	assert.Equal(t, "-7", FormatValue(int64(-7)))
	assert.Equal(t, "3.5", FormatValue(3.5))
	assert.Equal(t, "true", FormatValue(true))
	assert.Equal(t, "7", FormatValue(uint8(7)))
	// 纯 token 裸输出，无需引号
	assert.Equal(t, "txt", FormatValue("txt"))
	// time.Time → RFC 3339 字面量
	ts := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	assert.Equal(t, "`2026-01-02T03:04:05Z`", FormatValue(ts))
	// nil / 零值 → 空串字面量
	assert.Equal(t, "``", FormatValue(nil))
	assert.Equal(t, "``", FormatValue(time.Time{}))
	// 全数值类型分支
	assert.Equal(t, "1", FormatValue(int8(1)))
	assert.Equal(t, "2", FormatValue(int16(2)))
	assert.Equal(t, "3", FormatValue(int32(3)))
	assert.Equal(t, "4", FormatValue(uint(4)))
	assert.Equal(t, "5", FormatValue(uint16(5)))
	assert.Equal(t, "6", FormatValue(uint32(6)))
	assert.Equal(t, "7", FormatValue(uint64(7)))
	assert.Equal(t, "2.5", FormatValue(float32(2.5)))
}

func TestConditionBuilders(t *testing.T) {
	assert.Equal(t, "status:=open", Equal("status", "open"))
	assert.Equal(t, "status:open", Fuzzy("status", "open"))
	assert.Equal(t, "name:=Rob*", Prefix("name", "Rob"))
	// Prefix 剥离用户传入的 *（防加宽匹配面）
	assert.Equal(t, "name:=Rob*", Prefix("name", "Rob*"))
	assert.Equal(t, "status:!=draft", NotEqual("status", "draft"))
	assert.Equal(t, "price:>10", GreaterThan("price", 10))
	assert.Equal(t, "price:>=10", GreaterOrEqual("price", 10))
	assert.Equal(t, "price:<99", LessThan("price", 99))
	assert.Equal(t, "price:<=99", LessOrEqual("price", 99))
	assert.Equal(t, "price:[10..99]", Between("price", 10, 99))
	assert.Equal(t, "tags:=[a, b]", In("tags", []any{"a", "b"}))
	assert.Equal(t, "tags:[a, b]", FuzzyIn("tags", []any{"a", "b"}))
	assert.Equal(t, "tags:!=[c]", NotIn("tags", []any{"c"}))
	assert.Equal(t, ":!deleted_at", NotExists("deleted_at"))

	// 特殊字符属性名反引号包裹
	assert.Equal(t, "`release-date`:>1", GreaterThan("release-date", 1))
}

func TestInEmptyListNoop(t *testing.T) {
	// 空列表不可表达恒假/恒真 → 空串（调用方 fail-closed）
	assert.Equal(t, "", In("tags", nil))
	assert.Equal(t, "", In("tags", []any{}))
	assert.Equal(t, "", NotIn("tags", nil))
}

func TestAndOr(t *testing.T) {
	assert.Equal(t, "a && b", And("a", "b"))
	assert.Equal(t, "a", And("a", ""))
	assert.Equal(t, "", And("", ""))
	assert.Equal(t, "(a || b)", Or("a", "b"))
	assert.Equal(t, "", Or("", ""))
	assert.Equal(t, "a && b && c", And("a", "b", "c"))
	assert.Equal(t, "(a || b || c)", Or("a", "b", "c"))
}
