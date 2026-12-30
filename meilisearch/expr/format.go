package expr

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// 过滤表达式转义助手。
//
// Meilisearch 过滤器是字符串表达式语言，值与属性名均可改变表达式结构
// （注入 AND/OR/括号/新过滤器）。规则对齐官方语法：
//   - 字符串值用单引号包裹，内部 \ → \\、' → \'；
//   - 属性名仅由 [A-Za-z0-9_] 段（点分嵌套）构成时原样输出，
//     否则整体用双引号包裹并转义；
//   - 数值/布尔字面量原样输出（保证数值比较走数值语义而非字典序）。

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

// QuoteAttr 输出过滤器/排序中可用的属性名。
// 点分嵌套路径逐段校验；任一段含特殊字符时整体双引号包裹并转义，
// 同时剥离控制字符（防止借换行/制表符拆分表达式）。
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
	var b strings.Builder
	b.Grow(len(field) + 2)
	b.WriteByte('"')
	for i := 0; i < len(field); i++ {
		c := field[i]
		switch c {
		case '\\', '"':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// QuoteString 输出过滤器中单引号包裹的字符串字面量。
func QuoteString(v string) string {
	v = sanitizeControl(v)
	var b strings.Builder
	b.Grow(len(v) + 2)
	b.WriteByte('\'')
	for i := 0; i < len(v); i++ {
		c := v[i]
		switch c {
		case '\\', '\'':
			b.WriteByte('\\')
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	b.WriteByte('\'')
	return b.String()
}

// FormatScalar 把来自 FilterCondition 的字符串值渲染为过滤器字面量：
// 可解析为数值/布尔的透传（走数值/布尔比较语义），其余按字符串字面量转义。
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

// FormatValue 把任意 Go 值渲染为过滤器字面量。
// 支持数值/布尔/字符串/time.Time（RFC 3339，Meilisearch 原生支持的日期格式）；
// 其余类型按 fmt.Sprint 字符串降级处理。nil/零值无对应字面量，按空串处理
// （"字段为 NULL" 语义请使用 IsNull / IsNotNull）。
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
		return FormatScalar(sanitizeControl(fmt.Sprint(v)))
	}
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
