package typesense

// Repository 全路径离线测试（fake client，见 fakeclient_test.go）。

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-utils/mapper"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	api "github.com/typesense/typesense-go/v4/typesense/api"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	sharedPagination "github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/typesense/filter"
	"github.com/tx7do/go-crud/typesense/mixin"
	"github.com/tx7do/go-crud/typesense/query"
	"github.com/tx7do/go-crud/viewer"
)

func pagingReq(mutation func(*paginationV1.PagingRequest)) *paginationV1.PagingRequest {
	req := &paginationV1.PagingRequest{}
	if mutation != nil {
		mutation(req)
	}
	return req
}

func ptrStr(s string) *string { return &s }
func ptrU64(v uint64) *uint64 { return &v }

func mapperForTest() *mapper.CopierMapper[tEntity, tEntity] {
	return mapper.NewCopierMapper[tEntity, tEntity]()
}

// ---------- 列表 ----------

func TestRepository_ListWithPaging_FilterOnly(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}, {ID: 2, Title: "b"}})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		page := uint32(1)
		size := uint32(10)
		r.Page = &page
		r.PageSize = &size
		r.FilteringType = &paginationV1.PagingRequest_FilterExpr{
			FilterExpr: &paginationV1.FilterExpr{
				Type: paginationV1.ExprType_AND,
				Conditions: []*paginationV1.FilterCondition{
					{
						Field:      "title",
						Op:         paginationV1.Operator_EQ,
						ValueOneof: &paginationV1.FilterCondition_Value{Value: "a"},
					},
				},
			},
		}
	})

	dtos, total, err := repo.ListWithPaging(tcCtxPlatform, req)
	require.NoError(t, err)
	assert.Len(t, dtos, 2)
	assert.Equal(t, int64(2), total) // Found 精确

	require.NotEmpty(t, fc.searchParams)
	params := fc.searchParams[0]
	require.NotNil(t, params.FilterBy)
	assert.Equal(t, "title:=a", *params.FilterBy)
	assert.Equal(t, "", *params.Q) // q 为空即纯过滤浏览
}

func TestRepository_ListWithPaging_TenantInjection(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1, Title: "a", TenantID: mixin.TenantID{TenantID: 7}}})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})

	// 租户业务视图：filter_by 自动并入 tenant_id:=7
	_, _, err := repo.ListWithPaging(tcCtx7, req)
	require.NoError(t, err)
	require.NotEmpty(t, fc.searchParams)
	require.NotNil(t, fc.searchParams[0].FilterBy)
	assert.Equal(t, "tenant_id:=7", *fc.searchParams[0].FilterBy)

	// 平台视图：不注入
	fc.searchParams = nil
	_, _, err = repo.ListWithPaging(tcCtxPlatform, req)
	require.NoError(t, err)
	require.NotEmpty(t, fc.searchParams)
	assert.Nil(t, fc.searchParams[0].FilterBy)
}

func TestRepository_ListWithPaging_SortingAndFieldMask(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
		r.OrderBy = ptrStr("id desc")
		r.FieldMask = &fieldmaskpb.FieldMask{Paths: []string{"id", "title"}}
	})

	_, _, err := repo.ListWithPaging(tcCtxPlatform, req)
	require.NoError(t, err)

	require.NotEmpty(t, fc.searchParams)
	params := fc.searchParams[0]
	require.NotNil(t, params.SortBy)
	assert.Equal(t, "id:desc", *params.SortBy)
	require.NotNil(t, params.IncludeFields)
	assert.Equal(t, "id,title", *params.IncludeFields)
}

func TestRepository_ListWithPaging_Token(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 42, Title: "cursor page"}})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		r.Token = ptrStr(sharedPagination.EncodeAndSign(42, sharedPagination.TokenSecret()))
		r.Offset = ptrU64(10) // 与 mongodb/meilisearch 一致：此语境下 offset 充当 pageSize
	})

	_, _, err := repo.ListWithPaging(tcCtxPlatform, req)
	require.NoError(t, err)

	require.NotEmpty(t, fc.searchParams)
	params := fc.searchParams[0]
	require.NotNil(t, params.FilterBy)
	assert.Contains(t, *params.FilterBy, "id:>42")
	assert.Equal(t, 10, *params.Limit)
}

func TestRepository_ListWithPagination_OffsetBased(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)

	req := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_OffsetBased{
			OffsetBased: &paginationV1.OffsetBasedPagination{Offset: 20, Limit: 5},
		},
	}

	_, _, err := repo.ListWithPagination(tcCtxPlatform, req)
	require.NoError(t, err)
	require.NotEmpty(t, fc.searchParams)
	assert.Equal(t, 20, *fc.searchParams[0].Offset)
	assert.Equal(t, 5, *fc.searchParams[0].Limit)
}

func TestRepository_ListWithPagination_NoPagingClamp(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)

	req := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_NoPaging{NoPaging: &paginationV1.NoPaging{}},
	}

	_, _, err := repo.ListWithPagination(tcCtxPlatform, req)
	require.NoError(t, err)
	require.NotEmpty(t, fc.searchParams)
	assert.Equal(t, 10000, *fc.searchParams[0].Limit)
}

func TestRepository_ListWithPaging_UnsupportedOperatorPropagates(t *testing.T) {
	_, repo := newFakeRepo[tEntity](t)

	req := pagingReq(func(r *paginationV1.PagingRequest) {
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

	_, _, err := repo.ListWithPaging(tcCtxPlatform, req)
	assert.ErrorIs(t, err, filter.ErrUnsupportedOperator)
}

func TestRepository_ListWithPaging_QueryJSONString(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
		r.FilteringType = &paginationV1.PagingRequest_Query{Query: `{"title":"a"}`}
	})

	_, total, err := repo.ListWithPaging(tcCtxPlatform, req)
	require.NoError(t, err)
	assert.Equal(t, int64(1), total)
	require.NotEmpty(t, fc.searchParams)
	require.NotNil(t, fc.searchParams[0].FilterBy)
	assert.Equal(t, "title:=a", *fc.searchParams[0].FilterBy)
}

func TestRepository_ListNilRequests(t *testing.T) {
	_, repo := newFakeRepo[tEntity](t)

	_, _, err := repo.ListWithPaging(tcCtxPlatform, nil)
	assert.Error(t, err)

	_, _, err = repo.ListWithPagination(tcCtxPlatform, nil)
	assert.Error(t, err)
}

// ---------- Get / GetByID ----------

func TestRepository_Get(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1, Title: "target"}})

	qb := query.NewQueryBuilder()
	qb.SetEqual("title", "target")

	dto, err := repo.Get(tcCtxPlatform, qb, nil)
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "target", dto.Title)

	// 无命中 → ErrDocumentNotFound
	fc.docs = nil
	qb = query.NewQueryBuilder()
	_, err = repo.Get(tcCtxPlatform, qb, nil)
	assert.ErrorIs(t, err, ErrDocumentNotFound)
}

func TestRepository_GetByID(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}, {ID: 2, Title: "b"}})

	dto, err := repo.GetByID(tcCtxPlatform, "2", nil)
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "b", dto.Title)

	// 不存在 → ErrDocumentNotFound
	_, err = repo.GetByID(tcCtxPlatform, "404", nil)
	assert.ErrorIs(t, err, ErrDocumentNotFound)

	// 空 id → ErrInvalidRequest
	_, err = repo.GetByID(tcCtxPlatform, "", nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// 租户不一致 → 折叠为 ErrDocumentNotFound（无存在性泄露）
	fc.docs = docsOf(t, []tEntity{tEntity{ID: 2, Title: "b", TenantID: mixin.TenantID{TenantID: 9}}})
	_, err = repo.GetByID(tcCtx7, "2", nil)
	assert.ErrorIs(t, err, ErrDocumentNotFound)
	assert.NotErrorIs(t, err, errTenantMismatch)
}

// ---------- Create / BatchCreate ----------

func TestRepository_Create_Upsert(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)

	dto := &tEntity{ID: 10, Title: "new"}
	created, err := repo.Create(tcCtxPlatform, dto)
	require.NoError(t, err)
	require.NotNil(t, created)
	assert.Equal(t, "new", created.Title)

	// 捕获面：upsert 动作 + 文档下发
	require.Len(t, fc.upsertedDocs, 1)
	assert.Equal(t, float64(10), fc.upsertedDocs[0][0]["id"])

	// 提交失败 → ErrInsertDocument
	fc2, repo2 := newFakeRepo[tEntity](t)
	fc2.upsertErr = assert.AnError
	_, err = repo2.Create(tcCtxPlatform, &tEntity{ID: 1})
	assert.ErrorIs(t, err, ErrInsertDocument)
}

func TestRepository_Create_TenantEnforced(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)

	// 租户业务视图：tenant_id 被强制覆盖为 7
	dto := &tEntity{ID: 10, Title: "new", TenantID: mixin.TenantID{TenantID: 99}}
	_, err := repo.Create(tcCtx7, dto)
	require.NoError(t, err)
	require.Len(t, fc.upsertedDocs, 1)
	assert.Equal(t, float64(7), fc.upsertedDocs[0][0]["tenant_id"])

	// 缺 ViewerContext → fail-closed
	_, repo2 := newFakeRepo[tEntity](t)
	_, err = repo2.Create(context.Background(), &tEntity{ID: 11})
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

func TestRepository_Create_NilDTO(t *testing.T) {
	_, repo := newFakeRepo[tEntity](t)
	_, err := repo.Create(tcCtxPlatform, nil)
	assert.Error(t, err)
}

func TestRepository_BatchCreate(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.importSuccess = true

	dtos, err := repo.BatchCreate(tcCtxPlatform, []*tEntity{
		{ID: 1, Title: "a"},
		nil,
		{ID: 2, Title: "b"},
	})
	require.NoError(t, err)
	require.Len(t, dtos, 2)
	require.Len(t, fc.importedDocs, 1)
	require.Len(t, fc.importedDocs[0], 2) // nil 被跳过

	// 空入参直接返回
	dtos, err = repo.BatchCreate(tcCtxPlatform, nil)
	require.NoError(t, err)
	assert.Empty(t, dtos)
}

func TestRepository_BatchCreate_PartialFailure(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.importSuccess = false

	_, err := repo.BatchCreate(tcCtxPlatform, []*tEntity{{ID: 1}})
	assert.ErrorIs(t, err, ErrBatchInsertDocument)
}

// ---------- Update / UpdateByID ----------

func TestRepository_UpdateByFilter(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}, {ID: 2, Title: "b"}})

	qb := query.NewQueryBuilder()
	qb.SetEqual("title", "a")

	dtos, err := repo.Update(tcCtxPlatform, qb, map[string]any{"status": "archived"})
	require.NoError(t, err)
	require.Len(t, dtos, 2)

	// 捕获面：原生按过滤更新（filter_by + patch）
	require.NotEmpty(t, fc.updatedFilters)
	assert.Equal(t, "title:=a", fc.updatedFilters[0])
	require.NotEmpty(t, fc.updatedPatches)
	assert.Equal(t, "archived", fc.updatedPatches[0]["status"])

	// 无命中 → ErrDocumentNotFound（过滤器非空但无匹配文档）
	fc.docs = nil
	qb = query.NewQueryBuilder()
	qb.SetEqual("title", "missing")
	_, err = repo.Update(tcCtxPlatform, qb, map[string]any{"status": "x"})
	assert.ErrorIs(t, err, ErrDocumentNotFound)
}

func TestRepository_Update_Guards(t *testing.T) {
	_, repo := newFakeRepo[tEntity](t)

	_, err := repo.Update(tcCtxPlatform, nil, map[string]any{"a": 1})
	assert.Error(t, err)

	qb := query.NewQueryBuilder()
	_, err = repo.Update(tcCtxPlatform, qb, nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// 空过滤器 fail-closed
	_, err = repo.Update(tcCtxPlatform, qb, map[string]any{"a": 1})
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestRepository_UpdateByID(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}})

	dto, err := repo.UpdateByID(tcCtxPlatform, "1", map[string]any{"title": "z"})
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "z", dto.Title)

	_, err = repo.UpdateByID(tcCtxPlatform, "", map[string]any{"a": 1})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.UpdateByID(tcCtxPlatform, "1", nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

// ---------- Delete ----------

func TestRepository_DeleteByFilter(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1}, {ID: 2}, {ID: 3}})

	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "gone")

	deleted, err := repo.Delete(tcCtxPlatform, qb)
	require.NoError(t, err)
	assert.Equal(t, int64(3), deleted)
	require.NotEmpty(t, fc.deletedFilters)
	assert.Equal(t, "status:=gone", fc.deletedFilters[0])
	assert.Empty(t, fc.docs)

	// 空过滤器 → fail-closed
	qb = query.NewQueryBuilder()
	_, err = repo.Delete(tcCtxPlatform, qb)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// 租户视图：过滤器自动并入租户条件
	fc2, repo2 := newFakeRepo[tEntity](t)
	fc2.docs = docsOf(t, []tEntity{{ID: 1}})
	qb = query.NewQueryBuilder()
	qb.SetEqual("status", "gone")
	_, err = repo2.Delete(tcCtx7, qb)
	require.NoError(t, err)
	assert.Equal(t, "status:=gone && tenant_id:=7", fc2.deletedFilters[0])
}

func TestRepository_DeleteByID(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1}, {ID: 2}})

	require.NoError(t, repo.DeleteByID(tcCtxPlatform, "1"))
	assert.Equal(t, []string{"1"}, fc.deletedDocIDs)
	assert.Len(t, fc.docs, 1)

	assert.ErrorIs(t, repo.DeleteByID(tcCtxPlatform, ""), ErrInvalidRequest)
}

// ---------- Count / Exists ----------

func TestRepository_Count(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{{ID: 1}, {ID: 2}, {ID: 3}})
	fc.searchResult = &api.SearchResult{Found: intPtrForTest(123), Hits: docsToHitsForTest(fc.docs)}

	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "open")

	count, err := repo.Count(tcCtxPlatform, qb)
	require.NoError(t, err)
	assert.Equal(t, int64(123), count)
}

func TestRepository_Exists(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)

	fc.docs = docsOf(t, []tEntity{{ID: 1}})
	qb := query.NewQueryBuilder()
	exists, err := repo.Exists(tcCtxPlatform, qb)
	require.NoError(t, err)
	assert.True(t, exists)

	fc.docs = nil
	qb = query.NewQueryBuilder()
	exists, err = repo.Exists(tcCtxPlatform, qb)
	require.NoError(t, err)
	assert.False(t, exists)
}

// ---------- SearchWithPaging ----------

func TestRepository_SearchWithPaging(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	repo.WithQueryBy("title", "status")
	fc.docs = docsOf(t, []tEntity{{ID: 1, Title: "太空电梯"}, {ID: 2, Title: "电梯故障"}})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		page := uint32(1)
		size := uint32(10)
		r.Page = &page
		r.PageSize = &size
	})

	res, err := repo.SearchWithPaging(tcCtxPlatform, "电梯", req,
		WithHighlight("<em>", "</em>", "title"),
		WithFacets("status"),
		WithNumTypos(1),
		WithPrefix(false),
		WithDropTokensThreshold(1),
		WithTypoTokensThreshold(10),
		WithSplitJoinTokens("fallback"),
		WithMaxFacetValues(20),
		WithUseCache(60),
		WithPinnedHits("1:1"),
		WithHiddenHits("2"),
	)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Len(t, res.Items, 2)
	assert.Equal(t, int64(2), res.Total) // Found 精确

	require.NotEmpty(t, fc.searchParams)
	params := fc.searchParams[0]
	assert.Equal(t, "电梯", *params.Q)
	require.NotNil(t, params.QueryBy)
	assert.Equal(t, "title,status", *params.QueryBy)
	require.NotNil(t, params.HighlightStartTag)
	assert.Equal(t, "<em>", *params.HighlightStartTag)
	require.NotNil(t, params.FacetBy)
	assert.Equal(t, "status", *params.FacetBy)
	require.NotNil(t, params.NumTypos)
	assert.Equal(t, "1", *params.NumTypos)
	require.NotNil(t, params.Prefix)
	assert.Equal(t, "false", *params.Prefix)
	assert.Equal(t, 20, *params.MaxFacetValues)
	require.NotNil(t, params.UseCache)
	assert.True(t, *params.UseCache)
}

func TestRepository_SearchWithPaging_QueryByRequired(t *testing.T) {
	// 裸仓库（未 WithQueryBy）：Typesense 对空 q 也要求 query_by → fail-closed
	fc := &fakeAPIClient{}
	c, err := NewClient(WithAPIClient(fc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	bareRepo := NewRepository[tEntity, tEntity](c, "coll", mapperForTest(), nil)

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})

	// 未提供 query_by（WithQueryBy / WithQueryByRefs 均无）→ fail-closed
	_, err = bareRepo.SearchWithPaging(tcCtxPlatform, "电梯", req)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// WithQueryBy 选项补上后放行
	_, err = bareRepo.SearchWithPaging(tcCtxPlatform, "电梯", req, WithQueryBy("title"))
	require.NoError(t, err)

	// 仓库级 WithQueryByRefs 亦自动注入（空 q 浏览同样生效）
	_, repo := newFakeRepo[tEntity](t)
	_, err = repo.SearchWithPaging(tcCtxPlatform, "", req)
	require.NoError(t, err)
}

func TestRepository_SearchWithPaging_FacetDecode(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fieldName := "status"
	count := 3
	value := "open"
	fc.searchResult = &api.SearchResult{
		Found: intPtrForTest(4),
		Hits:  &[]api.SearchResultHit{},
		FacetCounts: &[]api.FacetCounts{{
			FieldName: &fieldName,
			Counts: &[]struct {
				Count       *int                    `json:"count,omitempty"`
				Highlighted *string                 `json:"highlighted,omitempty"`
				Parent      *map[string]interface{} `json:"parent,omitempty"`
				Value       *string                 `json:"value,omitempty"`
			}{{Count: &count, Value: &value}},
		}},
	}

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})

	res, err := repo.SearchWithPaging(tcCtxPlatform, "", req, WithFacets("status"))
	require.NoError(t, err)
	assert.Equal(t, int64(4), res.Total)
	assert.Equal(t, map[string]map[string]int64{"status": {"open": 3}}, res.FacetDistribution)
	require.NotNil(t, res.Response)
}

func TestRepository_SearchWithPaging_TenantMismatchFailClosed(t *testing.T) {
	fc, repo := newFakeRepo[tEntity](t)
	fc.docs = docsOf(t, []tEntity{
		tEntity{ID: 1, Title: "ok", TenantID: mixin.TenantID{TenantID: 7}},
		tEntity{ID: 2, Title: "bad", TenantID: mixin.TenantID{TenantID: 9}}, // 异租户文档
	})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})

	// 命中后租户校验兜底：异租户文档中断检索（fail-closed）
	_, err := repo.SearchWithPaging(tcCtx7, "电梯", req, WithQueryBy("title"))
	assert.ErrorIs(t, err, errTenantMismatch)
}

func TestRepository_SearchNilRequest(t *testing.T) {
	_, repo := newFakeRepo[tEntity](t)
	_, err := repo.SearchWithPaging(tcCtxPlatform, "q", nil)
	assert.Error(t, err)
}

// ---------- 辅助函数 ----------

func TestPatchToMap(t *testing.T) {
	m, err := patchToMap(map[string]any{"a": 1})
	require.NoError(t, err)
	assert.Equal(t, 1, m["a"])

	pm := map[string]any{"b": 2}
	m, err = patchToMap(&pm)
	require.NoError(t, err)
	assert.Equal(t, 2, m["b"])

	var npm *map[string]any
	_, err = patchToMap(npm)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	m, err = patchToMap(`{"c":3}`)
	require.NoError(t, err)
	assert.Equal(t, float64(3), m["c"])

	_, err = patchToMap("{bad")
	assert.ErrorIs(t, err, ErrInvalidRequest)

	m, err = patchToMap([]byte(`{"d":4}`))
	require.NoError(t, err)
	assert.Equal(t, float64(4), m["d"])

	_, err = patchToMap(nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestDecodeDocument_Error(t *testing.T) {
	// 字段类型不匹配 → ErrUnmarshalResponse
	_, err := decodeDocument[tEntity](map[string]any{"id": "not-a-number"})
	assert.ErrorIs(t, err, ErrUnmarshalResponse)
}

func TestDecodeFacetCounts(t *testing.T) {
	assert.Nil(t, decodeFacetCounts(nil))

	fieldName := "status"
	count := 3
	value := "open"
	dist := decodeFacetCounts(&[]api.FacetCounts{{
		FieldName: &fieldName,
		Counts: &[]struct {
			Count       *int                    `json:"count,omitempty"`
			Highlighted *string                 `json:"highlighted,omitempty"`
			Parent      *map[string]interface{} `json:"parent,omitempty"`
			Value       *string                 `json:"value,omitempty"`
		}{{Count: &count, Value: &value}},
	}})
	assert.Equal(t, map[string]map[string]int64{"status": {"open": 3}}, dist)
}

// ---------- 测试辅助 ----------

func intPtrForTest(i int) *int { return &i }

func docsToHitsForTest(docs []map[string]any) *[]api.SearchResultHit {
	hits := make([]api.SearchResultHit, 0, len(docs))
	for i := range docs {
		doc := docs[i]
		hits = append(hits, api.SearchResultHit{Document: &doc})
	}
	return &hits
}
