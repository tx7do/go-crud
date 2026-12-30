// Package expr 构建 Meilisearch 过滤表达式片段。
//
// Meilisearch 过滤器是与 MongoDB DSL / OpenSearch DSL 并列的字符串表达式语言，
// 支持 = / != / > / >= / < / <= / IN / NOT IN / EXISTS / IS NULL / IS NOT NULL /
// BETWEEN（v TO v）/ AND / OR / NOT。本包输出转义后的单一条件或 AND/OR 组合，
// 供 query.Builder 与 filter.StructuredFilter 复用；不解析服务端响应。
//
// 所有条件构造函数对属性名与值做统一转义（见 format.go）：
// 属性名含特殊字符时双引号包裹；字符串值单引号包裹；数值/布尔原样。
package expr

import "strings"

// Equal 生成 `field = value`。
func Equal(field string, value any) string {
	return QuoteAttr(field) + " = " + FormatValue(value)
}

// NotEqual 生成 `field != value`。
func NotEqual(field string, value any) string {
	return QuoteAttr(field) + " != " + FormatValue(value)
}

// GreaterThan 生成 `field > value`。
func GreaterThan(field string, value any) string {
	return QuoteAttr(field) + " > " + FormatValue(value)
}

// GreaterOrEqual 生成 `field >= value`。
func GreaterOrEqual(field string, value any) string {
	return QuoteAttr(field) + " >= " + FormatValue(value)
}

// LessThan 生成 `field < value`。
func LessThan(field string, value any) string {
	return QuoteAttr(field) + " < " + FormatValue(value)
}

// LessOrEqual 生成 `field <= value`。
func LessOrEqual(field string, value any) string {
	return QuoteAttr(field) + " <= " + FormatValue(value)
}

// Between 生成 `field start TO end`（两端闭区间）。
func Between(field string, start, end any) string {
	return QuoteAttr(field) + " " + FormatValue(start) + " TO " + FormatValue(end)
}

// In 生成 `field IN [v1, v2, ...]`；空列表返回恒假表达式
// （field IS NULL AND field IS NOT NULL，与 mongodb 模块空 IN 语义一致）。
func In(field string, values []any) string {
	literals := make([]string, 0, len(values))
	for _, v := range values {
		literals = append(literals, FormatValue(v))
	}
	if len(literals) == 0 {
		return IsNull(field) + " AND " + IsNotNull(field)
	}
	return QuoteAttr(field) + " IN [" + strings.Join(literals, ", ") + "]"
}

// NotIn 生成 `field NOT IN [v1, v2, ...]`；空列表返回空串（无约束）。
func NotIn(field string, values []any) string {
	literals := make([]string, 0, len(values))
	for _, v := range values {
		literals = append(literals, FormatValue(v))
	}
	if len(literals) == 0 {
		return ""
	}
	return QuoteAttr(field) + " NOT IN [" + strings.Join(literals, ", ") + "]"
}

// Exists 生成 `field EXISTS`（字段存在即真，空值也算存在）。
func Exists(field string) string {
	return QuoteAttr(field) + " EXISTS"
}

// NotExists 生成 `field NOT EXISTS`。
func NotExists(field string) string {
	return QuoteAttr(field) + " NOT EXISTS"
}

// IsNull 生成 `field IS NULL`（字段存在且值为 null）。
func IsNull(field string) string {
	return QuoteAttr(field) + " IS NULL"
}

// IsNotNull 生成 `field IS NOT NULL`。
func IsNotNull(field string) string {
	return QuoteAttr(field) + " IS NOT NULL"
}

// Or 用 OR 连接条件片段并整体加括号（调用方按单一条件并入 AND 链时保持优先级）；
// 空片段被跳过，全空返回空串。
func Or(conds ...string) string {
	joined := join(" OR ", conds)
	if joined == "" {
		return ""
	}
	return "(" + joined + ")"
}

// And 用 AND 连接条件片段；空片段被跳过。
func And(conds ...string) string {
	return join(" AND ", conds)
}

// join 以 sep 连接非空片段。
func join(sep string, parts []string) string {
	kept := make([]string, 0, len(parts))
	for _, p := range parts {
		if strings.TrimSpace(p) != "" {
			kept = append(kept, p)
		}
	}
	return strings.Join(kept, sep)
}
