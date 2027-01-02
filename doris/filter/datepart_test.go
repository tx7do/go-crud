package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/tx7do/go-crud/doris/query"
)

// TestDatePartField 覆盖 Doris date part 表达式构造的全部分支。
func TestDatePartField(t *testing.T) {
	poc := NewProcessor()

	// 合法 date part + 合法字段
	assert.Equal(t, "YEAR(created_at)", poc.DatePartField("YEAR", "createdAt"))
	assert.Equal(t, "MONTH(created_at)", poc.DatePartField("month", "created_at"))

	// 非法 date part → 空串
	assert.Empty(t, poc.DatePartField("notapart", "created_at"))
	assert.Empty(t, poc.DatePartField("", "created_at"))

	// 空字段 → 空串
	assert.Empty(t, poc.DatePartField("YEAR", "   "))
	assert.Empty(t, poc.DatePartField("YEAR", ""))

	// 字段名经 snake_case 后非合法标识符 → 空串（防注入）
	assert.Empty(t, poc.DatePartField("YEAR", "1abc"))
}

// TestJsonbField 覆盖 JSON 字段表达式构造的分支。
func TestJsonbField(t *testing.T) {
	poc := NewProcessor()

	// 合法
	assert.Equal(t, "JSONExtractString(user_meta, 'key')", poc.JsonbField("key", "userMeta"))

	// 空值
	assert.Empty(t, poc.JsonbField("", "field"))
	assert.Empty(t, poc.JsonbField("key", ""))
	assert.Empty(t, poc.JsonbField("key", "   "))

	// 列名非法
	assert.Empty(t, poc.JsonbField("key", "1bad"))
	// JSON key 非法
	assert.Empty(t, poc.JsonbField("bad key", "field"))
}

// TestSearchAndContains 补充 Search / InsensitiveRegex 等辅助构造分支。
func TestSearchHelpers(t *testing.T) {
	poc := NewProcessor()
	qb := query.NewQueryBuilder("events", nil)

	// Search 正常与空值
	got := poc.Search(qb, "title", "abc")
	assert.NotNil(t, got)
	w, args := got.BuildWhereParam()
	assert.Contains(t, w, "title LIKE ?")
	assert.Equal(t, "%abc%", args[0])

	assert.NotNil(t, poc.Search(qb, "title", "   "))
	assert.NotNil(t, poc.Search(qb, "bad col", "abc")) // colExpr 为空时不追加

	// InsensitiveRegex 正常与空值
	got2 := poc.InsensitiveRegex(qb, "title", "abc")
	assert.NotNil(t, got2)
	w2, _ := got2.BuildWhereParam()
	assert.Contains(t, w2, "match(lower(title), lower(?))")

	assert.NotNil(t, poc.InsensitiveRegex(qb, "title", ""))
}
