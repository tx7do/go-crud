// Package expr 构建 Typesense filter_by 表达式片段。
//
// Typesense 过滤器是与 MongoDB DSL / Meilisearch 表达式并列的字符串表达式语言：
// 精确匹配 `:=`、词级模糊匹配 `:`、不等于 `:!=`、排除列表 `:!=[...]`、
// 数值比较 `> >= < <=`、闭区间 `[a..b]`、多值 `:[v1, v2]`、前缀 `v*`、
// 组合 `&&`（AND）/ `||`（OR，需 v27+）。本包输出转义后的单一条件或
// AND/OR 组合，供 query.Builder 与 filter.StructuredFilter 复用。
//
// 语法对齐官方文档（v30）：https://typesense.org/docs/latest/api/search.html
package expr

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// 语法约定（对齐官方文档）：
//   - 值：含空格/特殊字符时用反引号包裹（`` `Running Shoes` ``）；
//     数值/布尔原样；反引号与控制字符在值内被剥离（无法转义，防注入）；
//   - 属性名：仅 [A-Za-z0-9_] 段（点分嵌套）原样输出，其余整体反引号包裹。

const identifierChars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_"

// IsSafeAttrSegment 判断单个属性段是否为安全标识符（无需引号包裹）。
func IsSafeAttrSegment(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !strings.ContainsRune(identifierChars, rune(s[i])) {
			return false
		}
	}
	return true
}

// QuoteAttr 输出 filter_by / sort_by 中可用的属性名。
// 点分嵌套路径逐段校验；任一段含特殊字符时整体反引号包裹。
func QuoteAttr(field string) string {
	field = sanitizeControl(field)
	if field == "" {
		return ""
	}
	parts := strings.Split(field, ".")
	safe := true
	for _, p := range parts {
		if !IsSafeAttrSegment(p) {
			safe = false
			break
		}
	}
	if safe {
		return field
	}
	return "`" + strings.ReplaceAll(field, "`", "") + "`"
}

// QuoteString 输出 filter_by 中的值字面量。
// 含空白/特殊字符（非纯标识符 token）时反引号包裹；值内的反引号与
// 控制字符被剥离（Typesense 无反引号转义语法，剥离即堵死注入面）。
func QuoteString(v string) string {
	v = sanitizeControl(v)
	if v == "" {
		return "``"
	}
	if isBareToken(v) {
		return v
	}
	return "`" + strings.ReplaceAll(v, "`", "") + "`"
}

// isBareToken 判断值是否可作裸 token 输出（字母数字/_/-/. 组成且非保留字）。
func isBareToken(v string) bool {
	if v == "" {
		return false
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		switch {
		case strings.ContainsRune(identifierChars, rune(c)):
		case c == '-' || c == '.':
		default:
			return false
		}
	}
	// 布尔字面量裸输出合法；保留运算词需引号包裹避免改变表达式结构
	switch strings.ToLower(v) {
	case "true", "false":
		return true
	case "and", "or", "&&", "||", "not":
		return false
	}
	return true
}

// FormatScalar 把来自 FilterCondition 的字符串值渲染为 filter_by 字面量：
// 可解析为数值/布尔的透传（走数值/布尔比较语义），其余按值字面量转义。
func FormatScalar(v string) string {
	t := strings.TrimSpace(v)
	if t == "" {
		return QuoteString(v)
	}
	if t == "true" || t == "false" {
		return t
	}
	if _, err := strconv.ParseInt(t, 10, 64); err == nil {
		return t
	}
	if _, err := strconv.ParseFloat(t, 64); err == nil {
		return t
	}
	return QuoteString(v)
}

// FormatValue 把任意 Go 值渲染为 filter_by 字面量。
// 支持数值/布尔/字符串/time.Time（RFC 3339 字面量，注意数值时间戳更利于排序）；
// 其余类型按 fmt.Sprint 字符串降级处理。nil/零值无对应字面量，按空串处理
// （Typesense 无 IS NULL 语义）。
func FormatValue(v any) string {
	switch t := v.(type) {
	case nil:
		return QuoteString("")
	case string:
		return FormatScalar(t)
	case bool:
		if t {
			return "true"
		}
		return "false"
	case int:
		return strconv.FormatInt(int64(t), 10)
	case int8:
		return strconv.FormatInt(int64(t), 10)
	case int16:
		return strconv.FormatInt(int64(t), 10)
	case int32:
		return strconv.FormatInt(int64(t), 10)
	case int64:
		return strconv.FormatInt(t, 10)
	case uint:
		return strconv.FormatUint(uint64(t), 10)
	case uint8:
		return strconv.FormatUint(uint64(t), 10)
	case uint16:
		return strconv.FormatUint(uint64(t), 10)
	case uint32:
		return strconv.FormatUint(uint64(t), 10)
	case uint64:
		return strconv.FormatUint(t, 10)
	case float32:
		return strconv.FormatFloat(float64(t), 'f', -1, 32)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	case time.Time:
		if t.IsZero() {
			return QuoteString("")
		}
		return QuoteString(t.Format(time.RFC3339Nano))
	default:
		return FormatScalar(sanitizeControl(fmtSprint(v)))
	}
}

// fmtSprint 非 nil 且带 String 方法的值用其字符串形式，否则 fmt 降级。
func fmtSprint(v any) string {
	type stringer interface{ String() string }
	if s, ok := v.(stringer); ok {
		return s.String()
	}
	return fmt.Sprint(v)
}

// sanitizeControl 剥离控制字符（含 \r \n \t），防止借控制符拆分表达式。
func sanitizeControl(s string) string {
	if !strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}
