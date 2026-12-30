package sorting

import (
	"testing"

	"github.com/stretchr/testify/assert"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/meilisearch/query"
)

func TestBuildOrderClause(t *testing.T) {
	ss := NewStructuredSorting()
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClause(qb, []*paginationV1.Sorting{
		{Field: "price", Direction: paginationV1.Sorting_ASC},
		{Field: "createdAt", Direction: paginationV1.Sorting_DESC},
	})

	assert.Equal(t, []string{"price:asc", "created_at:desc"}, qb.BuildSearch().Sort)
}

func TestBuildOrderClauseSkipsInvalid(t *testing.T) {
	ss := NewStructuredSorting()
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClause(qb, []*paginationV1.Sorting{
		nil,
		{Field: "  ", Direction: paginationV1.Sorting_ASC},
		{Field: "id", Direction: paginationV1.Sorting_ASC},
	})

	assert.Equal(t, []string{"id:asc"}, qb.BuildSearch().Sort)
}

func TestBuildOrderClauseEmpty(t *testing.T) {
	ss := NewStructuredSorting()
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClause(qb, nil)
	assert.Empty(t, qb.BuildSearch().Sort)
}

func TestBuildOrderClauseWithDefaultField(t *testing.T) {
	ss := NewStructuredSorting()

	// orders 为空 → 使用默认字段
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClauseWithDefaultField(qb, nil, "id", true)
	assert.Equal(t, []string{"id:desc"}, qb.BuildSearch().Sort)

	// orders 非空 → 默认字段被忽略
	qb = query.NewQueryBuilder()
	_ = ss.BuildOrderClauseWithDefaultField(qb, []*paginationV1.Sorting{
		{Field: "price", Direction: paginationV1.Sorting_ASC},
	}, "id", true)
	assert.Equal(t, []string{"price:asc"}, qb.BuildSearch().Sort)

	// 默认字段为空 → 无排序
	qb = query.NewQueryBuilder()
	_ = ss.BuildOrderClauseWithDefaultField(qb, nil, "", false)
	assert.Empty(t, qb.BuildSearch().Sort)
}

func TestDottedField(t *testing.T) {
	ss := NewStructuredSorting()
	qb := query.NewQueryBuilder()
	_ = ss.BuildOrderClause(qb, []*paginationV1.Sorting{
		{Field: "rating.users", Direction: paginationV1.Sorting_DESC},
	})
	assert.Equal(t, []string{"rating.users:desc"}, qb.BuildSearch().Sort)
}
