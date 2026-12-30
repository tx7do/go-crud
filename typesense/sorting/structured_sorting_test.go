package sorting

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/typesense/query"
)

func TestBuildOrderClause(t *testing.T) {
	ss := NewStructuredSorting()
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClause(qb, []*paginationV1.Sorting{
		{Field: "price", Direction: paginationV1.Sorting_ASC},
		{Field: "createdAt", Direction: paginationV1.Sorting_DESC},
	})

	req := qb.BuildSearch()
	require.NotNil(t, req.SortBy)
	assert.Equal(t, "price:asc,created_at:desc", *req.SortBy)
}

func TestBuildOrderClauseSkipsInvalid(t *testing.T) {
	ss := NewStructuredSorting()
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClause(qb, []*paginationV1.Sorting{
		nil,
		{Field: "  ", Direction: paginationV1.Sorting_ASC},
		{Field: "_text_match", Direction: paginationV1.Sorting_DESC}, // 相关性字段跳过（默认行为已含）
		{Field: "id", Direction: paginationV1.Sorting_ASC},
	})

	req := qb.BuildSearch()
	require.NotNil(t, req.SortBy)
	assert.Equal(t, "id:asc", *req.SortBy)
}

func TestBuildOrderClauseEmpty(t *testing.T) {
	ss := NewStructuredSorting()
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClause(qb, nil)
	assert.Nil(t, qb.BuildSearch().SortBy)
}

func TestBuildOrderClauseWithDefaultField(t *testing.T) {
	ss := NewStructuredSorting()

	// orders 为空 → 使用默认字段
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClauseWithDefaultField(qb, nil, "id", true)
	req := qb.BuildSearch()
	require.NotNil(t, req.SortBy)
	assert.Equal(t, "id:desc", *req.SortBy)

	// orders 非空 → 默认字段被忽略
	qb = query.NewQueryBuilder()
	_ = ss.BuildOrderClauseWithDefaultField(qb, []*paginationV1.Sorting{
		{Field: "price", Direction: paginationV1.Sorting_ASC},
	}, "id", true)
	req = qb.BuildSearch()
	require.NotNil(t, req.SortBy)
	assert.Equal(t, "price:asc", *req.SortBy)

	// 默认字段为空 → 无排序
	qb = query.NewQueryBuilder()
	_ = ss.BuildOrderClauseWithDefaultField(qb, nil, "", false)
	assert.Nil(t, qb.BuildSearch().SortBy)
}

func TestDottedField(t *testing.T) {
	ss := NewStructuredSorting()
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClause(qb, []*paginationV1.Sorting{
		{Field: "rating.users", Direction: paginationV1.Sorting_DESC},
	})
	req := qb.BuildSearch()
	require.NotNil(t, req.SortBy)
	assert.Equal(t, "rating.users:desc", *req.SortBy)
}
