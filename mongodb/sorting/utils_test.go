package sorting

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestToDirection 布尔方向转字符串。
// 注意：toDirection 目前未被包内其他代码引用（BuildOrderClause 直接使用 ±1），
// 属遗留辅助函数；此处直接测试以保证其行为契约不回归。
func TestToDirection(t *testing.T) {
	assert.Equal(t, "DESC", toDirection(true))
	assert.Equal(t, "ASC", toDirection(false))
}
