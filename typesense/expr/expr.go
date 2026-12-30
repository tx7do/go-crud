package expr

import "strings"

// 条件构造：字段名与值经 format.go 统一转义。
//
// 语义对齐官方文档（`:=` 精确 / `:` 词级模糊 / `:!=` 不等 / `:!` 排除）。

// Equal 生成 `field := value`（精确匹配，不等同于词级模糊）。
func Equal(field string, value any) string {
	return QuoteAttr(field) + ":=" + FormatValue(value)
}

// Fuzzy 生成 `field: value`（词级模糊匹配，匹配含该词的值；性能优于精确匹配）。
// 对应 LIKE / CONTAINS 类算子的最近语义。
func Fuzzy(field string, value any) string {
	return QuoteAttr(field) + ":" + FormatValue(value)
}

// Prefix 生成 `field:=prefix*`（精确前缀匹配）。
// prefix 内的 `*` 先于转义剥离（防止客户端加宽匹配面）。
func Prefix(field string, prefix any) string {
	if s, ok := prefix.(string); ok {
		s = strings.ReplaceAll(s, "*", "")
		return QuoteAttr(field) + ":=" + FormatValue(s) + "*"
	}
	p := strings.ReplaceAll(FormatValue(prefix), "*", "")
	return QuoteAttr(field) + ":=" + p + "*"
}

// NotEqual 生成 `field:!=value`。
func NotEqual(field string, value any) string {
	return QuoteAttr(field) + ":!=" + FormatValue(value)
}

// GreaterThan 生成 `field:>value`。
func GreaterThan(field string, value any) string {
	return QuoteAttr(field) + ":>" + FormatValue(value)
}

// GreaterOrEqual 生成 `field:>=value`。
func GreaterOrEqual(field string, value any) string {
	return QuoteAttr(field) + ":>=" + FormatValue(value)
}

// LessThan 生成 `field:<value`。
func LessThan(field string, value any) string {
	return QuoteAttr(field) + ":<" + FormatValue(value)
}

// LessOrEqual 生成 `field:<=value`。
func LessOrEqual(field string, value any) string {
	return QuoteAttr(field) + ":<=" + FormatValue(value)
}

// Between 生成 `field:[start..end]`（原生闭区间语法）。
func Between(field string, start, end any) string {
	return QuoteAttr(field) + ":[" + FormatValue(start) + ".." + FormatValue(end) + "]"
}

// In 生成 `field:=[v1, v2, ...]`（精确多值匹配）。
// 空列表不可表达恒假（Typesense 无 IS NULL 语义），返回空串由调用方 fail-closed。
func In(field string, values []any) string {
	literals := make([]string, 0, len(values))
	for _, v := range values {
		literals = append(literals, FormatValue(v))
	}
	if len(literals) == 0 {
		return ""
	}
	return QuoteAttr(field) + ":=[" + strings.Join(literals, ", ") + "]"
}

// FuzzyIn 生成 `field:[v1, v2, ...]`（词级模糊多值匹配）。
func FuzzyIn(field string, values []any) string {
	literals := make([]string, 0, len(values))
	for _, v := range values {
		literals = append(literals, FormatValue(v))
	}
	if len(literals) == 0 {
		return ""
	}
	return QuoteAttr(field) + ":[" + strings.Join(literals, ", ") + "]"
}

// NotIn 生成 `field:!=[v1, v2, ...]`（排除多值）。
// 空列表不可表达恒真（无过滤即全量），返回空串。
func NotIn(field string, values []any) string {
	literals := make([]string, 0, len(values))
	for _, v := range values {
		literals = append(literals, FormatValue(v))
	}
	if len(literals) == 0 {
		return ""
	}
	return QuoteAttr(field) + ":!=[" + strings.Join(literals, ", ") + "]"
}

// NotExists 生成 `:!field`（字段不存在/无值排除）。
func NotExists(field string) string {
	return ":!" + QuoteAttr(field)
}

// And 用 && 连接条件片段；空片段被跳过。
func And(conds ...string) string {
	return join(" && ", conds)
}

// Or 用 || 连接条件片段并整体加括号（调用方按单一条件并入 AND 链时保持优先级；
// || 需 Typesense Server v27+）；空片段被跳过，全空返回空串。
func Or(conds ...string) string {
	joined := join(" || ", conds)
	if joined == "" {
		return ""
	}
	return "(" + joined + ")"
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
