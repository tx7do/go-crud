package pagination

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-crud/meilisearch/query"
	shared "github.com/tx7do/go-crud/pagination"
)

func TestOffsetPaginator(t *testing.T) {
	p := NewOffsetPaginator()

	qb := query.NewQueryBuilder()
	_ = p.BuildClause(qb, 20, 10)

	req := qb.BuildSearch()
	assert.Equal(t, int64(20), req.Offset)
	assert.Equal(t, int64(10), req.Limit)

	// limit 无效 → 共享分页器钳制为下限 1（clampLimit [1, MaxLimit]）
	qb = query.NewQueryBuilder()
	_ = p.BuildClause(qb, 20, 0)
	req = qb.BuildSearch()
	assert.Equal(t, int64(20), req.Offset)
	assert.Equal(t, int64(1), req.Limit)

	// limit 超过共享 MaxLimit 时被钳制
	qb = query.NewQueryBuilder()
	_ = p.BuildClause(qb, 0, 100000)
	req = qb.BuildSearch()
	assert.Equal(t, int64(100), req.Limit)
}

func TestPagePaginator(t *testing.T) {
	p := NewPagePaginator()

	qb := query.NewQueryBuilder()
	_ = p.BuildClause(qb, 3, 20)

	require.True(t, qb.IsPageMode())
	req := qb.BuildSearch()
	assert.Equal(t, int64(3), req.Page)
	assert.Equal(t, int64(20), *req.HitsPerPage)

	// size 无效 → 保留 SetPage 默认页大小语义
	qb = query.NewQueryBuilder()
	_ = p.BuildClause(qb, 2, 0)
	require.True(t, qb.IsPageMode())
	req = qb.BuildSearch()
	assert.Equal(t, int64(2), req.Page)
	assert.Equal(t, query.DefaultPageSize, *req.HitsPerPage)
}

func TestTokenPaginator(t *testing.T) {
	p := NewTokenPaginator()

	// 无 token → 仅设置 limit（首页）
	qb := query.NewQueryBuilder()
	_ = p.BuildClause(qb, "", 10)
	req := qb.BuildSearch()
	assert.Equal(t, int64(10), req.Limit)
	assert.Equal(t, "", qb.BuildFilter())

	// 非法 token → 仅设置 limit
	qb = query.NewQueryBuilder()
	_ = p.BuildClause(qb, "broken-token", 10)
	req = qb.BuildSearch()
	assert.Equal(t, int64(10), req.Limit)
	assert.Equal(t, "", qb.BuildFilter())

	// 合法 token → keyset 谓词 id > last_id 合并进过滤器
	qb = query.NewQueryBuilder()
	_ = p.BuildClause(qb, shared.EncodeAndSign(42, shared.TokenSecret()), 10)
	req = qb.BuildSearch()
	assert.Equal(t, int64(10), req.Limit)
	assert.Contains(t, qb.BuildFilter(), "id > 42")
}

func TestTokenPaginatorKeepsExistingFilter(t *testing.T) {
	p := NewTokenPaginator()

	// 游标条件与已有过滤条件 AND 合并（不覆盖租户/用户过滤）
	qb := query.NewQueryBuilder()
	qb.SetEqual("tenant_id", 7)
	_ = p.BuildClause(qb, shared.EncodeAndSign(42, shared.TokenSecret()), 10)
	assert.Equal(t, "tenant_id = 7 AND id > 42", qb.BuildFilter())
}
