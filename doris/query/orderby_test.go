package query

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBuilderOrderBy 覆盖 OrderBy 的各分支：空串、JSON 点路径、非法表达式 panic、升/降序。
func TestBuilderOrderBy(t *testing.T) {
	qb := NewQueryBuilder("t", nil)

	// 空串不追加排序
	qb.OrderBy("   ", true)
	sql, _ := qb.Build()
	assert.NotContains(t, strings.ToUpper(sql), "ORDER BY")

	// 普通列：snake_case + 升/降序
	qb2 := NewQueryBuilder("t", nil)
	qb2.OrderBy("created_at", false).OrderBy("userName", true)
	sql2, _ := qb2.Build()
	assert.Contains(t, sql2, "ORDER BY created_at ASC, user_name DESC")

	// 点路径：JSONExtractString(col, 'key')，key 保留原样（可含点）
	qb3 := NewQueryBuilder("t", nil)
	qb3.OrderBy("meta.key", false)
	sql3, _ := qb3.Build()
	assert.Contains(t, sql3, "JSONExtractString(meta, 'key')")

	qb3b := NewQueryBuilder("t", nil)
	qb3b.OrderBy("meta.a.b", false)
	sql3b, _ := qb3b.Build()
	assert.Contains(t, sql3b, "JSONExtractString(meta, 'a.b')")

	// 表别名点路径：别名转 snake_case
	qb3c := NewQueryBuilder("t", nil)
	qb3c.OrderBy("userLog.key", false)
	sql3c, _ := qb3c.Build()
	assert.Contains(t, sql3c, "JSONExtractString(user_log, 'key')")

	// 非法表达式 panic
	assert.Panics(t, func() {
		NewQueryBuilder("t", nil).OrderBy("a;drop", false)
	})
	assert.Panics(t, func() {
		NewQueryBuilder("t", nil).OrderBy("a--comment", false)
	})
	// 点前缀非法标识符也 panic
	assert.Panics(t, func() {
		NewQueryBuilder("t", nil).OrderBy("bad name.key", false)
	})
}

// TestBuilderDebugLog 覆盖 EnableDebug + logDebug 的调试输出分支（默认 nop logger，安全）。
func TestBuilderDebugLog(t *testing.T) {
	qb := NewQueryBuilder("t", nil).EnableDebug()
	require.NotNil(t, qb)
	// debug 模式下 logDebug 走真正的日志调用（全局默认为 nop logger）
	qb.logDebug("test message")

	// 非 debug 模式 logDebug 为 no-op
	NewQueryBuilder("t", nil).logDebug("quiet message")

	// WithLogger(nil) 不改变全局 logger（覆盖 nil 分支）
	qb.WithLogger(nil)
	assert.Equal(t, "t", qb.TableName())
}
