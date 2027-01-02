package sorting

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestToDirection 验证内部方向转换函数的两个分支。
// 注意：该函数当前未被 BuildScope 使用（后者内联了 ASC/DESC 字面量），
// 属于待清理的死代码，此处测试仅保证其行为正确。
func TestToDirection(t *testing.T) {
	assert.Equal(t, "DESC", toDirection(true))
	assert.Equal(t, "ASC", toDirection(false))
}
