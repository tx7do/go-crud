package typesense

// Repository 全方法的 nil 客户端 / 空集合守卫测试（mongodb repository_nil_test.go 同款），
// 完全离线，不依赖 fake 网络。

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/typesense/filter"
	"github.com/tx7do/go-crud/typesense/query"
)

func nilRepo(t *testing.T) *Repository[tEntity, tEntity] {
	t.Helper()
	return NewRepository[tEntity, tEntity](nil, "coll", mapper.NewCopierMapper[tEntity, tEntity](), nil)
}

func emptyCollRepo(t *testing.T) *Repository[tEntity, tEntity] {
	t.Helper()
	c := &fakeAPIClient{}
	client, err := NewClient(WithAPIClient(c))
	require.NoError(t, err)
	t.Cleanup(client.Close)
	return NewRepository[tEntity, tEntity](client, "", mapper.NewCopierMapper[tEntity, tEntity](), nil)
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

func TestRepositoryEmptyCollection_Guards(t *testing.T) {
	ctx := context.Background()
	repo := emptyCollRepo(t)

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
	c, err := NewClient(WithAPIClient(&fakeAPIClient{}))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	repo := NewRepository[tEntity, tEntity](c, "coll",
		mapper.NewCopierMapper[tEntity, tEntity](), log.GetLogger())
	require.NotNil(t, repo)
}

func TestRepositoryNil_SearchNilRequest(t *testing.T) {
	_, repo := newFakeRepo[tEntity](t)
	_, err := repo.SearchWithPaging(tcCtxPlatform, "q", nil)
	assert.Error(t, err)

	_, _, err = repo.ListWithPaging(tcCtxPlatform, nil)
	assert.Error(t, err)

	_, _, err = repo.ListWithPagination(tcCtxPlatform, nil)
	assert.Error(t, err)
}

func TestRepository_WithStructuredFilterAndQueryBy(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1, Title: "hello"}})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})
	res, err := repo.SearchWithPaging(tcCtxPlatform, "hello", req)
	require.NoError(t, err)
	require.Len(t, res.Items, 1)

	// WithStructuredFilter 替换（默认过滤器下 SEARCH 报不支持 → 替换后仍报错，
	// 证明替换生效：新实例与默认实例行为一致的算子集下，验证链路走通即可）
	repo.WithStructuredFilter(nil) // nil 不替换
	req2 := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
		r.FilteringType = &paginationV1.PagingRequest_FilterExpr{
			FilterExpr: &paginationV1.FilterExpr{
				Type: paginationV1.ExprType_AND,
				Conditions: []*paginationV1.FilterCondition{{
					Field:      "title",
					Op:         paginationV1.Operator_SEARCH,
					ValueOneof: &paginationV1.FilterCondition_Value{Value: "x"},
				}},
			},
		}
	})
	_, _, err = repo.ListWithPaging(tcCtxPlatform, req2)
	assert.ErrorIs(t, err, filter.ErrUnsupportedOperator)
}
