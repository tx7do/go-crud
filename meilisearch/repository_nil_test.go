package meilisearch

// Repository 全方法的 nil 客户端 / 空索引守卫测试（mongodb repository_nil_test.go 同款），
// 完全离线，不依赖 fake 网络。

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/meilisearch/query"
)

// nilRepo 零客户端仓库（NewClient 成功但 svc 未注入 → ErrClientNotInitialized 路径用 fake）。
func nilRepo(t *testing.T) *Repository[tEntity, tEntity] {
	t.Helper()
	return NewRepository[tEntity, tEntity](nil, "idx", mapper.NewCopierMapper[tEntity, tEntity](), nil)
}

// emptyIndexRepo 客户端可用但索引名为空。
func emptyIndexRepo(t *testing.T) *Repository[tEntity, tEntity] {
	t.Helper()
	c := newFakeClient(t)
	return NewRepository[tEntity, tEntity](c, "", mapper.NewCopierMapper[tEntity, tEntity](), nil)
}

func TestRepositoryNil_Guards(t *testing.T) {
	ctx := context.Background()
	repo := nilRepo(t)

	qb := query.NewQueryBuilder()

	_, _, err := repo.ListWithPaging(ctx, &paginationV1.PagingRequest{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, _, err = repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, err = repo.Get(ctx, qb, nil)
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, err = repo.GetByID(ctx, "1", nil)
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, err = repo.Create(ctx, &tEntity{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, err = repo.BatchCreate(ctx, []*tEntity{{}})
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, err = repo.Update(ctx, qb, map[string]any{"a": 1})
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, err = repo.UpdateByID(ctx, "1", map[string]any{"a": 1})
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, err = repo.Delete(ctx, qb)
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	assert.ErrorIs(t, repo.DeleteByID(ctx, "1"), ErrClientNotInitialized)

	_, err = repo.Count(ctx, qb)
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, err = repo.Exists(ctx, qb)
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	_, err = repo.SearchWithPaging(ctx, "q", &paginationV1.PagingRequest{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
}

func TestRepositoryEmptyIndex_Guards(t *testing.T) {
	ctx := context.Background()
	repo := emptyIndexRepo(t)

	qb := query.NewQueryBuilder()

	_, _, err := repo.ListWithPaging(ctx, &paginationV1.PagingRequest{})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, _, err = repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.Get(ctx, qb, nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.GetByID(ctx, "1", nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.Create(ctx, &tEntity{})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.BatchCreate(ctx, []*tEntity{{}})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.Update(ctx, qb, map[string]any{"a": 1})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.UpdateByID(ctx, "1", map[string]any{"a": 1})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.Delete(ctx, qb)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	assert.ErrorIs(t, repo.DeleteByID(ctx, "1"), ErrInvalidRequest)

	_, err = repo.Count(ctx, qb)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.Exists(ctx, qb)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.SearchWithPaging(ctx, "q", &paginationV1.PagingRequest{})
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestRepositoryNil_LoggerOption(t *testing.T) {
	// logger != nil 分支：NewRepository 不 panic
	c := newFakeClient(t)
	repo := NewRepository[tEntity, tEntity](c, "idx",
		mapper.NewCopierMapper[tEntity, tEntity](), log.GetLogger())
	require.NotNil(t, repo)
}

func TestRepositoryNil_SearchNilRequest(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)
	_, err := repo.SearchWithPaging(fcCtxPlatform, "q", nil)
	assert.Error(t, err)

	_, _, err = repo.ListWithPaging(fcCtxPlatform, nil)
	assert.Error(t, err)

	_, _, err = repo.ListWithPagination(fcCtxPlatform, nil)
	assert.Error(t, err)
}
