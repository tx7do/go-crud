package query

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestEscapeValue 覆盖字符串转义、数值直出、布尔与 NULL、默认 %v 回退。
func TestEscapeValue(t *testing.T) {
	assert.Equal(t, "NULL", escapeValue(nil))

	// 字符串加单引号，内部单引号翻倍转义
	assert.Equal(t, "'alice'", escapeValue("alice"))
	assert.Equal(t, "'O''Brien'", escapeValue("O'Brien"))

	// 数值类型不加引号
	assert.Equal(t, "1", escapeValue(1))
	assert.Equal(t, "42", escapeValue(int64(42)))
	assert.Equal(t, "7", escapeValue(uint8(7)))
	assert.Equal(t, "1.5", escapeValue(1.5))
	assert.Equal(t, "2", escapeValue(float32(2)))

	// 布尔转 TRUE/FALSE
	assert.Equal(t, "TRUE", escapeValue(true))
	assert.Equal(t, "FALSE", escapeValue(false))

	// 其他类型走 %v 回退并加引号
	assert.Equal(t, "'[1 2]'", escapeValue([]int{1, 2}))
}
