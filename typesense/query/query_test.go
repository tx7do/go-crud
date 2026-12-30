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
	assert.Equal(t, "status:=open && price:>10", qb.BuildFilter())
}

func TestFilterBaseMergedWithWhere(t *testing.T) {
	// SetFilter 整体替换根表达式；Where 注入的租户/游标条件与之 && 合并
	qb := NewQueryBuilder()
	qb.SetFilter("status:=open && price:>10")
	qb.Where("tenant_id:=7")
	assert.Equal(t, "(status:=open && price:>10) && tenant_id:=7", qb.BuildFilter())
}

func TestConditionMethods(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetNotEqual("status", "draft").
		SetIn("tags", []any{"a", "b"}).
		SetNotIn("tags", []any{"c"}).
		SetBetween("price", 10, 99).
		SetNotExists("deleted_at").
		SetEqual("active", true)

	want := "status:!=draft && tags:=[a, b] && tags:!=[c] && " +
		"price:[10..99] && :!deleted_at && active:=true"
	assert.Equal(t, want, qb.BuildFilter())
}

func TestComparisonMethods(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetGreaterThanOrEqual("price", 10).
		SetLessThan("price", 99).
		SetLessThanOrEqual("stock", 5).
		SetGreaterThan("weight", 1)
	assert.Equal(t, "price:>=10 && price:<99 && stock:<=5 && weight:>1", qb.BuildFilter())
}

func TestSort(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSort("price", true)
	qb.SetSort("createdAt", false) // 字段名归一由 sorting 子包负责，builder 原样透传
	qb.SetSortWithPriority([]string{"_text_match:desc"})

	req := qb.BuildSearch()
	require.NotNil(t, req.SortBy)
	assert.Equal(t, "price:asc,createdAt:desc,_text_match:desc", *req.SortBy)

	// 空字段名跳过
	qb = NewQueryBuilder()
	qb.SetSort("", true)
	assert.Nil(t, qb.BuildSearch().SortBy)
}

func TestSource(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSource("id", "title")
	qb.SetExcludeSource("body")

	req := qb.BuildSearch()
	require.NotNil(t, req.IncludeFields)
	assert.Equal(t, "id,title", *req.IncludeFields)
	require.NotNil(t, req.ExcludeFields)
	assert.Equal(t, "body", *req.ExcludeFields)
}

func TestTextSearchAndQueryBy(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetTextSearch("running shoes")
	qb.SetQueryBy("title", "brand")

	req := qb.BuildSearch()
	require.NotNil(t, req.Q)
	assert.Equal(t, "running shoes", *req.Q)
	require.NotNil(t, req.QueryBy)
	assert.Equal(t, "title,brand", *req.QueryBy)
}

func TestSkipLimit(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSkipLimit(20, 10)

	req := qb.BuildSearch()
	require.NotNil(t, req.Offset)
	assert.Equal(t, 20, *req.Offset)
	require.NotNil(t, req.Limit)
	assert.Equal(t, 10, *req.Limit)
	assert.False(t, qb.IsPageMode())
}

func TestSetLimitOnly(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetLimit(5)

	req := qb.BuildSearch()
	require.NotNil(t, req.Limit)
	assert.Equal(t, 5, *req.Limit)
	assert.Nil(t, req.Offset)
}

func TestSetSkipLimitInvalidLimit(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSkipLimit(20, 0)
	req := qb.BuildSearch()
	assert.Nil(t, req.Offset)
	assert.Nil(t, req.Limit)
}

func TestPageMode(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetPage(3, 20)

	require.True(t, qb.IsPageMode())
	req := qb.BuildSearch()
	require.NotNil(t, req.Page)
	assert.Equal(t, 3, *req.Page)
	require.NotNil(t, req.PerPage)
	assert.Equal(t, 20, *req.PerPage)
	assert.Nil(t, req.Offset) // offset/limit 模式不生效
}

func TestPageDefaults(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetPage(0, 0)

	require.True(t, qb.IsPageMode())
	req := qb.BuildSearch()
	assert.Equal(t, 1, *req.Page)
	assert.Equal(t, int(DefaultPageSize), *req.PerPage)
}

func TestNilReceiverSafety(t *testing.T) {
	var qb *Builder
	qb.Where("a:=1").SetFilter("b:=2").SetTextSearch("q").SetQueryBy("f").
		SetEqual("f", 1).SetNotEqual("f", 2).SetGreaterThan("f", 3).
		SetGreaterThanOrEqual("f", 4).SetLessThan("f", 5).SetLessThanOrEqual("f", 6).
		SetBetween("f", 1, 2).SetIn("f", []any{1}).SetNotIn("f", nil).
		SetNotExists("f").SetSort("f", true).SetSortWithPriority(nil).SetSource().
		SetExcludeSource().SetSkipLimit(1, 2).SetLimit(0).SetPage(1, 1)
	assert.Equal(t, "", qb.BuildFilter())
	assert.False(t, qb.IsPageMode())
	req := qb.BuildSearch()
	require.NotNil(t, req)
}
