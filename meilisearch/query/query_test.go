package query

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFilterComposition(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetEqual("status", "open")
	qb.SetGreaterThan("price", 10)
	assert.Equal(t, "status = 'open' AND price > 10", qb.BuildFilter())
}

func TestFilterBaseMergedWithWhere(t *testing.T) {
	// SetFilter 整体替换根表达式；Where 注入的租户/游标条件与之 AND 合并
	qb := NewQueryBuilder()
	qb.SetFilter("status = 'open' AND price > 10")
	qb.Where("tenant_id = 7")
	assert.Equal(t, "(status = 'open' AND price > 10) AND tenant_id = 7", qb.BuildFilter())
}

func TestFilterEmpty(t *testing.T) {
	assert.Equal(t, "", NewQueryBuilder().BuildFilter())
	assert.Equal(t, "status = 1", func() string { qb := NewQueryBuilder(); qb.SetEqual("status", 1); return qb.BuildFilter() }())
}

func TestConditionMethods(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetNotEqual("status", "draft").
		SetIn("tags", []any{"a", "b"}).
		SetNotIn("tags", []any{"c"}).
		SetBetween("price", 10, 99).
		SetExists("date").
		SetNotExists("deleted_at").
		SetIsNull("overview").
		SetIsNotNull("title")

	want := "status != 'draft' AND tags IN ['a', 'b'] AND tags NOT IN ['c'] AND " +
		"price 10 TO 99 AND date EXISTS AND deleted_at NOT EXISTS AND " +
		"overview IS NULL AND title IS NOT NULL"
	assert.Equal(t, want, qb.BuildFilter())
}

func TestComparisonMethods(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetGreaterThanOrEqual("price", 10).
		SetLessThan("price", 99).
		SetLessThanOrEqual("stock", 5).
		SetGreaterThan("weight", 1)
	assert.Equal(t, "price >= 10 AND price < 99 AND stock <= 5 AND weight > 1", qb.BuildFilter())
}

func TestBuilderNilReceiverSafety(t *testing.T) {
	// 零接收者方法链全部安全空转
	var qb *Builder
	qb.Where("a = 1").SetFilter("b = 2").SetTextSearch("q").
		SetEqual("f", 1).SetNotEqual("f", 2).SetGreaterThan("f", 3).
		SetGreaterThanOrEqual("f", 4).SetLessThan("f", 5).SetLessThanOrEqual("f", 6).
		SetBetween("f", 1, 2).SetIn("f", []any{1}).SetNotIn("f", nil).
		SetExists("f").SetNotExists("f").SetIsNull("f").SetIsNotNull("f").
		SetSort("f", true).SetSortWithPriority(nil).SetSource().
		SetSkipLimit(1, 2).SetLimit(0).SetPage(1, 1)
	assert.Empty(t, qb.BuildFilter())

	// SetSort 空字段名 → 跳过
	qb2 := NewQueryBuilder()
	qb2.SetSort("", true)
	assert.Empty(t, qb2.BuildSearch().Sort)
}

func TestInEmptyAlwaysFalse(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetIn("tags", nil)
	assert.Equal(t, "tags IS NULL AND tags IS NOT NULL", qb.BuildFilter())
}

func TestSort(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSort("price", true)
	qb.SetSort("createdAt", false)   // 字段名归一由 sorting 子包负责，builder 原样透传
	qb.SetSort("release-date", true) // 特殊字符属性名带引号

	req := qb.BuildSearch()
	require.Len(t, req.Sort, 3)
	assert.Equal(t, []string{"price:asc", "createdAt:desc", `"release-date":asc`}, req.Sort)
}

func TestSetSortWithPriority(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSortWithPriority([]string{"id:asc"})
	assert.Equal(t, []string{"id:asc"}, qb.BuildSearch().Sort)
}

func TestSource(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSource("id", "title")

	req := qb.BuildSearch()
	assert.Equal(t, []string{"id", "title"}, req.AttributesToRetrieve)

	browseReq, _ := qb.BuildBrowse()
	assert.Equal(t, []string{"id", "title"}, browseReq.Fields)
}

func TestTextSearch(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetTextSearch("太空电梯")

	req := qb.BuildSearch()
	assert.Equal(t, "太空电梯", req.Query)

	// browse 端点无 q 参数
	browseReq, _ := qb.BuildBrowse()
	assert.Empty(t, browseReq.Filter)
	assert.Equal(t, int64(0), browseReq.Offset)
}

func TestSkipLimit(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSkipLimit(20, 10)

	req := qb.BuildSearch()
	assert.Equal(t, int64(20), req.Offset)
	assert.Equal(t, int64(10), req.Limit)
	assert.False(t, qb.IsPageMode())

	// browse 端点直接映射 offset/limit
	browseReq, _ := qb.BuildBrowse()
	assert.Equal(t, int64(20), browseReq.Offset)
	assert.Equal(t, int64(10), browseReq.Limit)
}

func TestSetLimitOnly(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetLimit(5)

	req := qb.BuildSearch()
	assert.Equal(t, int64(5), req.Limit)
	assert.Equal(t, int64(0), req.Offset)
}

func TestSetSkipLimitInvalidLimit(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSkipLimit(20, 0)
	req := qb.BuildSearch()
	assert.Equal(t, int64(0), req.Offset)
	assert.Equal(t, int64(0), req.Limit)
}

func TestPageMode(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetPage(3, 20)

	require.True(t, qb.IsPageMode())
	req := qb.BuildSearch()
	assert.Equal(t, int64(3), req.Page)
	require.NotNil(t, req.HitsPerPage)
	assert.Equal(t, int64(20), *req.HitsPerPage)
	assert.Equal(t, int64(0), req.Offset) // offset/limit 模式不生效

	// browse 端点无 page 参数：换算 offset = (page-1)*size
	browseReq, _ := qb.BuildBrowse()
	assert.Equal(t, int64(40), browseReq.Offset)
	assert.Equal(t, int64(20), browseReq.Limit)
}

func TestPageDefaults(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetPage(0, 0)

	require.True(t, qb.IsPageMode())
	req := qb.BuildSearch()
	assert.Equal(t, int64(1), req.Page)
	assert.Equal(t, int64(DefaultPageSize), *req.HitsPerPage)
}

func TestBrowseFilter(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetEqual("tenant_id", 7)
	qb.SetGreaterThan("id", 42)

	browseReq, filter := qb.BuildBrowse()
	assert.Equal(t, "tenant_id = 7 AND id > 42", filter)
	assert.Equal(t, filter, browseReq.Filter)
}

func TestBuildSearchNilSafety(t *testing.T) {
	// 零值 Builder 可安全构建
	var qb *Builder
	assert.Equal(t, "", qb.BuildFilter())
	assert.False(t, qb.IsPageMode())
	req := qb.BuildSearch()
	require.NotNil(t, req)
	assert.Empty(t, req.Query)
}
