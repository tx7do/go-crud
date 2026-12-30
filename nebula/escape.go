package nebula

// nGQL 字面量转义助手。
//
// NebulaGraph nGQL 是字符串语句语言：属性名/VID/字符串值均可改变语句结构
//（注入新子句）。规则：
//   - 属性名/tag 名/space 名仅 [A-Za-z0-9_] 段时原样输出，否则反引号包裹
//     （内嵌反引号剥离——nGQL 无反引号转义语法，剥离即堵死注入面）；
//   - 字符串值单引号包裹，内部 \ → \、' → \'；
//   - 数值/布尔原样；VID 恒为字符串字面量（vid_string 空间）。

import (
	"fmt"
	"strconv"
	"strings"
)

const identifierChars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_"

// isSafeIdent 判断是否为安全标识符（无需反引号包裹）。
func isSafeIdent(s string) bool {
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

// sanitizeControl 剥离控制字符（含 \r \n \t），防止借控制符拆分语句。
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

// QuoteIdent 输出 nGQL 标识符（tag/属性名/space 名）。
// 不安全标识符整体反引号包裹并剥离内嵌反引号与控制字符。
func QuoteIdent(name string) string {
	name = sanitizeControl(name)
	if name == "" {
		return ""
	}
	if isSafeIdent(name) {
		return name
	}
	return "`" + strings.ReplaceAll(name, "`", "") + "`"
}

// QuoteString 输出 nGQL 字符串字面量（单引号包裹，\ 与 ' 转义）。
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

// QuoteVID 输出 nGQL VID 字面量（vid_string 空间恒为字符串字面量）。
func QuoteVID(vid string) string {
	return QuoteString(vid)
}

// FormatScalar 把字符串值渲染为 nGQL 字面量：数值/布尔透传，其余字符串字面量。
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

// FormatValue 把任意 Go 值渲染为 nGQL 字面量（nil/零值按空串处理）。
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
	default:
		return FormatScalar(sanitizeControl(fmt.Sprint(v)))
	}
}

// atoiDefault 字符串转 int（失败返回默认值与错误）。
func atoiDefault(s string, def int) (int, error) {
	n := 0
	if s == "" {
		return def, nil
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("invalid number %q", s)
		}
		n = n*10 + int(s[i]-'0')
	}
	return n, nil
}
