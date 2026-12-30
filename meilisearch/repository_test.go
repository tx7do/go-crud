package meilisearch

// Repository 全路径离线测试（fake client，见 fakeclient_test.go）。

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-utils/mapper"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	meilisearch "github.com/meilisearch/meilisearch-go"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/meilisearch/filter"
	"github.com/tx7do/go-crud/meilisearch/mixin"
	"github.com/tx7do/go-crud/meilisearch/query"
	sharedPagination "github.com/tx7do/go-crud/pagination"
	"github.com/tx7do/go-crud/viewer"
)

func pagingReq(mutation func(*paginationV1.PagingRequest)) *paginationV1.PagingRequest {
	req := &paginationV1.PagingRequest{}
	if mutation != nil {
		mutation(req)
	}
	return req
}

func ptrUint64(v uint64) *uint64 { return &v }

func TestRepository_ListWithPaging_FilterOnly(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{
		{ID: 1, Title: "a"},
		{ID: 2, Title: "b"},
	})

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

	dtos, total, err := repo.ListWithPaging(fcCtxPlatform, req)
	require.NoError(t, err)
	assert.Len(t, dtos, 2)
	assert.Equal(t, int64(2), total)

	// browse 请求捕获面：过滤表达式正确下发
	require.NotEmpty(t, fi.browseRequests)
	assert.Equal(t, "title = 'a'", fi.browseRequests[0].Filter)
}

func TestRepository_ListWithPaging_TenantInjection(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	// 命中文档与租户 7 同租户（服务端过滤生效后的回放）
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "a", TenantID: mixin.TenantID{TenantID: 7}}})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})

	// 租户业务视图：过滤表达式自动并入 tenant_id = 7
	_, _, err := repo.ListWithPaging(fcCtx7, req)
	require.NoError(t, err)
	require.NotEmpty(t, fi.browseRequests)
	assert.Equal(t, "tenant_id = 7", fi.browseRequests[0].Filter)

	// 平台视图：不注入
	fi.browseRequests = nil
	_, _, err = repo.ListWithPaging(fcCtxPlatform, req)
	require.NoError(t, err)
	require.NotEmpty(t, fi.browseRequests)
	assert.Nil(t, fi.browseRequests[0].Filter)
}

func TestRepository_ListWithPaging_SortingAndFieldMask(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
		r.OrderBy = ptrString("id desc")
		r.FieldMask = &fieldmaskpb.FieldMask{Paths: []string{"id", "title"}}
	})

	_, _, err := repo.ListWithPaging(fcCtxPlatform, req)
	require.NoError(t, err)

	require.NotEmpty(t, fi.browseRequests)
	browse := fi.browseRequests[0]
	assert.Equal(t, []string{"id:desc"}, browse.Sort)
	assert.Equal(t, []string{"id", "title"}, browse.Fields)
}

func TestRepository_ListWithPaging_NilRequest(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)
	_, _, err := repo.ListWithPaging(fcCtxPlatform, nil)
	assert.Error(t, err)
}

func TestRepository_ListWithPagination_PageBased(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}, {ID: 2, Title: "b"}})

	req := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_PageBased{
			PageBased: &paginationV1.PageBasedPagination{Page: 2, PageSize: 1},
		},
	}

	_, total, err := repo.ListWithPagination(fcCtxPlatform, req)
	require.NoError(t, err)
	assert.Equal(t, int64(2), total) // browse 端点精确 Total

	require.NotEmpty(t, fi.browseRequests)
	assert.Equal(t, int64(1), fi.browseRequests[0].Offset) // (page-1)*size
	assert.Equal(t, int64(1), fi.browseRequests[0].Limit)
}

func TestRepository_ListWithPagination_OffsetBased(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)

	req := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_OffsetBased{
			OffsetBased: &paginationV1.OffsetBasedPagination{Offset: 20, Limit: 5},
		},
	}

	_, _, err := repo.ListWithPagination(fcCtxPlatform, req)
	require.NoError(t, err)
	require.NotEmpty(t, fi.browseRequests)
	assert.Equal(t, int64(20), fi.browseRequests[0].Offset)
	assert.Equal(t, int64(5), fi.browseRequests[0].Limit)
}

func TestRepository_ListWithPagination_NoPagingClamp(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)

	req := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_NoPaging{NoPaging: &paginationV1.NoPaging{}},
	}

	_, _, err := repo.ListWithPagination(fcCtxPlatform, req)
	require.NoError(t, err)
	require.NotEmpty(t, fi.browseRequests)
	// no_paging 兜底行数（共享 paginator.NoPagingMaxLimit）
	assert.Equal(t, int64(10000), fi.browseRequests[0].Limit)
}

func TestRepository_Get(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "target"}})

	qb := query.NewQueryBuilder()
	qb.SetEqual("title", "target")

	dto, err := repo.Get(fcCtxPlatform, qb, nil)
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "target", dto.Title)

	// 无命中 → ErrDocumentNotFound
	fi.docs = nil
	qb = query.NewQueryBuilder()
	qb.SetEqual("title", "missing")
	_, err = repo.Get(fcCtxPlatform, qb, nil)
	assert.ErrorIs(t, err, ErrDocumentNotFound)

	// 租户视图注入（命中文档同租户）
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "target", TenantID: mixin.TenantID{TenantID: 7}}})
	qb = query.NewQueryBuilder()
	_, err = repo.Get(fcCtx7, qb, nil)
	require.NoError(t, err)
	require.NotEmpty(t, fi.browseRequests)
	assert.Equal(t, "tenant_id = 7", fi.browseRequests[len(fi.browseRequests)-1].Filter)
}

func TestRepository_GetByID(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}, {ID: 2, Title: "b"}})

	dto, err := repo.GetByID(fcCtxPlatform, "2", nil)
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "b", dto.Title)

	// 不存在 → ErrDocumentNotFound（SDK 404 映射）
	_, err = repo.GetByID(fcCtxPlatform, "404", nil)
	assert.ErrorIs(t, err, ErrDocumentNotFound)

	// 租户不一致 → 折叠为 ErrDocumentNotFound（无存在性泄露，
	// 单条读路径不暴露 TENANT_MISMATCH 语义）
	fi.docs = docsOf(t, []tEntity{tEntity{ID: 2, Title: "b", TenantID: mixin.TenantID{TenantID: 9}}})
	_, err = repo.GetByID(fcCtx7, "2", nil)
	assert.ErrorIs(t, err, ErrDocumentNotFound)
	assert.NotErrorIs(t, err, errTenantMismatch)
}

func TestRepository_Create(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)

	dto := &tEntity{ID: 10, Title: "new"}
	created, err := repo.Create(fcCtxPlatform, dto)
	require.NoError(t, err)
	require.NotNil(t, created)
	assert.Equal(t, "new", created.Title)

	// 捕获面：文档携带主键选项，任务等待闭环
	require.Len(t, fi.addedDocs, 1)
	require.Len(t, fi.capturedOptions, 1)
	require.NotNil(t, fi.capturedOptions[0].PrimaryKey)
	assert.Equal(t, "id", *fi.capturedOptions[0].PrimaryKey)
	assert.Equal(t, float64(10), fi.addedDocs[0][0]["id"])

	// 任务终态失败 → ErrTaskFailed
	svc, fi2, repo2 := newFakeRepo[tEntity](t)
	svc.waitErr = &taskFailedForTest{}
	_, err = repo2.Create(fcCtxPlatform, &tEntity{ID: 1})
	require.Error(t, err)
	_ = fi2
}

func TestRepository_Create_TenantEnforced(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)

	// 租户业务视图：tenant_id 被强制覆盖为 7
	dto := &tEntity{ID: 10, Title: "new", TenantID: mixin.TenantID{TenantID: 99}}
	_, err := repo.Create(fcCtx7, dto)
	require.NoError(t, err)
	require.Len(t, fi.addedDocs, 1)
	assert.Equal(t, float64(7), fi.addedDocs[0][0]["tenant_id"])

	// 缺 ViewerContext → fail-closed
	_, _, repo2 := newFakeRepo[tEntity](t)
	_, err = repo2.Create(context.Background(), &tEntity{ID: 11})
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

func TestRepository_Create_NilDTO(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)
	_, err := repo.Create(fcCtxPlatform, nil)
	assert.Error(t, err)
}

func TestRepository_BatchCreate(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)

	dtos, err := repo.BatchCreate(fcCtxPlatform, []*tEntity{
		{ID: 1, Title: "a"},
		nil,
		{ID: 2, Title: "b"},
	})
	require.NoError(t, err)
	require.Len(t, dtos, 2)
	require.Len(t, fi.addedDocs, 1)
	require.Len(t, fi.addedDocs[0], 2) // nil 被跳过

	// 空入参直接返回
	dtos, err = repo.BatchCreate(fcCtxPlatform, nil)
	require.NoError(t, err)
	assert.Empty(t, dtos)
}

func TestRepository_UpdateByQuery(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}, {ID: 2, Title: "b"}})

	qb := query.NewQueryBuilder()
	qb.SetEqual("title", "a")

	dtos, err := repo.Update(fcCtxPlatform, qb, map[string]any{"status": "archived"})
	require.NoError(t, err)
	require.Len(t, dtos, 2)

	// 捕获面：按主键批量部分更新（仅主键 + patch 字段）
	require.NotEmpty(t, fi.updatedDocs)
	updates := fi.updatedDocs[0]
	require.Len(t, updates, 2)
	for _, upd := range updates {
		assert.Equal(t, "archived", upd["status"])
		require.Contains(t, upd, "id")
	}

	// 更新后内存文档集为部分合并语义
	assert.Len(t, fi.docs, 2)

	// 无命中 → ErrDocumentNotFound
	fi2docs := []map[string]any{}
	fi.docs = fi2docs
	qb = query.NewQueryBuilder()
	_, err = repo.Update(fcCtxPlatform, qb, map[string]any{"status": "x"})
	assert.ErrorIs(t, err, ErrDocumentNotFound)
}

func TestRepository_Update_NilBuilderOrPatch(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)

	_, err := repo.Update(fcCtxPlatform, nil, map[string]any{"a": 1})
	assert.Error(t, err)

	qb := query.NewQueryBuilder()
	_, err = repo.Update(fcCtxPlatform, qb, nil)
	assert.Error(t, err)
}

func TestRepository_UpdateByID(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}})

	dto, err := repo.UpdateByID(fcCtxPlatform, "1", map[string]any{"title": "z"})
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "z", dto.Title)
}

func TestRepository_Delete(t *testing.T) {
	svc, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1}, {ID: 2}, {ID: 3}})
	svc.waitTasks[105] = fakeTask(105, meilisearch.TaskStatusSucceeded, 3)

	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "gone")

	deleted, err := repo.Delete(fcCtxPlatform, qb)
	require.NoError(t, err)
	assert.Equal(t, int64(3), deleted)
	assert.Equal(t, "status = 'gone'", fi.deletedFilter)
	assert.Empty(t, fi.docs)

	// 空过滤器 → fail-closed
	qb = query.NewQueryBuilder()
	_, err = repo.Delete(fcCtxPlatform, qb)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// 租户视图：过滤器自动并入租户条件
	svc2, fi2, repo2 := newFakeRepo[tEntity](t)
	fi2.docs = docsOf(t, []tEntity{{ID: 1}})
	svc2.waitTasks[105] = fakeTask(105, meilisearch.TaskStatusSucceeded, 1)
	qb = query.NewQueryBuilder()
	qb.SetEqual("status", "gone")
	_, err = repo2.Delete(fcCtx7, qb)
	require.NoError(t, err)
	assert.Equal(t, "status = 'gone' AND tenant_id = 7", fi2.deletedFilter)
}

func TestRepository_DeleteByID(t *testing.T) {
	svc, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1}, {ID: 2}})
	svc.waitTasks[103] = fakeTask(103, meilisearch.TaskStatusSucceeded, 1)

	require.NoError(t, repo.DeleteByID(fcCtxPlatform, "1"))
	assert.Equal(t, []string{"1"}, fi.deletedIDs[0])
	assert.Len(t, fi.docs, 1)
}

func TestRepository_Count(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1}, {ID: 2}, {ID: 3}})
	fi.total = 123 // browse 端点精确 Total 与返回行数解耦

	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "open")

	count, err := repo.Count(fcCtxPlatform, qb)
	require.NoError(t, err)
	assert.Equal(t, int64(123), count)
}

func TestRepository_Exists(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)

	fi.docs = docsOf(t, []tEntity{{ID: 1}})
	qb := query.NewQueryBuilder()
	exists, err := repo.Exists(fcCtxPlatform, qb)
	require.NoError(t, err)
	assert.True(t, exists)

	fi.docs = nil
	qb = query.NewQueryBuilder()
	exists, err = repo.Exists(fcCtxPlatform, qb)
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestRepository_AsyncWriteMode(t *testing.T) {
	// waitForWrite=false：写入仅提交任务不等待，Delete 计数未知（0）
	fi := &fakeIndexManager{}
	svc := &fakeServiceManager{index: fi}
	c, err := NewClient(WithServiceManager(svc), WithWaitForWrite(false))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	repo := NewRepository[tEntity, tEntity](c, "idx", mapperForTest(), nil)

	_, err = repo.Create(fcCtxPlatform, &tEntity{ID: 1, Title: "a"})
	require.NoError(t, err)
	require.Len(t, fi.addedDocs, 1)

	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "x")
	fi.docs = docsOf(t, []tEntity{{ID: 1}})
	deleted, err := repo.Delete(fcCtxPlatform, qb)
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted) // 未等待任务，数量未知
}

func TestRepository_SearchWithPaging(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "太空电梯"}, {ID: 2, Title: "电梯故障"}})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		page := uint32(1)
		size := uint32(10)
		r.Page = &page
		r.PageSize = &size
	})

	res, err := repo.SearchWithPaging(fcCtxPlatform, "电梯", req,
		WithHighlight([]string{"title"}, "<em>", "</em>"),
		WithFacets("status"),
	)
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Len(t, res.Items, 2)
	assert.Equal(t, int64(2), res.Total)
	assert.True(t, res.TotalIsExact) // page 模式 → 精确 totalHits

	// 捕获面：q / 高亮 / facet 下发
	require.Len(t, fi.searchRequests, 1)
	sr := fi.searchRequests[0]
	assert.Equal(t, "电梯", sr.Query)
	assert.Equal(t, []string{"title"}, sr.AttributesToHighlight)
	assert.Equal(t, "<em>", sr.HighlightPreTag)
	assert.Equal(t, "</em>", sr.HighlightPostTag)
	assert.Equal(t, []string{"status"}, sr.Facets)

	// offset 模式 → 估算 Total
	req2 := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})
	res, err = repo.SearchWithPaging(fcCtxPlatform, "电梯", req2)
	require.NoError(t, err)
	assert.False(t, res.TotalIsExact)

	// 租户视图注入过滤器
	svc, fi2, repo2 := newFakeRepo[tEntity](t)
	_ = svc
	fi2.docs = nil
	req3 := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})
	_, err = repo2.SearchWithPaging(fcCtx7, "电梯", req3)
	require.NoError(t, err)
	require.Len(t, fi2.searchRequests, 1)
	assert.Equal(t, "tenant_id = 7", fi2.searchRequests[0].Filter)
}

// ---------- 辅助 ----------

func ptrString(s string) *string { return &s }

func mapperForTest() *mapper.CopierMapper[tEntity, tEntity] {
	return mapper.NewCopierMapper[tEntity, tEntity]()
}

// taskFailedForTest 模拟 WaitForTask 失败。
type taskFailedForTest struct{}

func (e *taskFailedForTest) Error() string { return "fake wait failure" }

// ---------- 补齐：分页 / 过滤入口路径 ----------

func TestRepository_ListWithPaging_Token(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 42, Title: "cursor page"}})

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		r.Token = ptrString(sharedPagination.EncodeAndSign(42, sharedPagination.TokenSecret()))
		r.Offset = ptrUint64(10) // 与 mongodb/opensearch 一致：此语境下 offset 充当 pageSize
	})

	_, _, err := repo.ListWithPaging(fcCtxPlatform, req)
	require.NoError(t, err)

	require.NotEmpty(t, fi.browseRequests)
	browse := fi.browseRequests[0]
	assert.Contains(t, browse.Filter, "id > 42") // keyset 谓词
	assert.Equal(t, int64(10), browse.Limit)
}

func TestRepository_ListWithPagination_TokenBased(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)

	req := &paginationV1.PaginationRequest{
		PaginationType: &paginationV1.PaginationRequest_TokenBased{
			TokenBased: &paginationV1.TokenBasedPagination{
				Token:    sharedPagination.EncodeAndSign(7, sharedPagination.TokenSecret()),
				PageSize: 5,
			},
		},
	}

	_, _, err := repo.ListWithPagination(fcCtxPlatform, req)
	require.NoError(t, err)
	require.NotEmpty(t, fi.browseRequests)
	assert.Contains(t, fi.browseRequests[0].Filter, "id > 7")
	assert.Equal(t, int64(5), fi.browseRequests[0].Limit)
}

func TestRepository_ListWithPaging_QueryJSONString(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}})

	// Query 语法（JSON 字符串）经 ConvertFilterByPagingRequest 归一为 FilterExpr
	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
		r.FilteringType = &paginationV1.PagingRequest_Query{Query: `{"title":"a"}`}
	})

	dtos, total, err := repo.ListWithPaging(fcCtxPlatform, req)
	require.NoError(t, err)
	assert.Len(t, dtos, 1)
	assert.Equal(t, int64(1), total)
	assert.Equal(t, "title = 'a'", fi.browseRequests[0].Filter)
}

func TestRepository_ListWithPaging_FilterAIPString(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "a"}})

	// Google AIP 语法字符串
	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
		r.FilteringType = &paginationV1.PagingRequest_Filter{Filter: `title = "a"`}
	})

	_, _, err := repo.ListWithPaging(fcCtxPlatform, req)
	require.NoError(t, err)
	assert.Equal(t, "title = 'a'", fi.browseRequests[0].Filter)
}

func TestRepository_ListWithPaging_UnsupportedOperatorPropagates(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
		r.FilteringType = &paginationV1.PagingRequest_FilterExpr{
			FilterExpr: &paginationV1.FilterExpr{
				Type: paginationV1.ExprType_AND,
				Conditions: []*paginationV1.FilterCondition{
					{Field: "title", Op: paginationV1.Operator_LIKE},
				},
			},
		}
	})

	_, _, err := repo.ListWithPaging(fcCtxPlatform, req)
	assert.ErrorIs(t, err, filter.ErrUnsupportedOperator)
}

func TestRepository_ListWithPaging_OrderByConversionError(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
		r.OrderBy = ptrString("!!!")
	})

	_, _, err := repo.ListWithPaging(fcCtxPlatform, req)
	assert.Error(t, err)
}

// ---------- 补齐：Get / UpdateByID / DeleteByID 参数守卫与错误路径 ----------

func TestRepository_Get_NilBuilderBrowsesAll(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{{ID: 1, Title: "first"}})

	dto, err := repo.Get(fcCtxPlatform, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, "first", dto.Title)

	// 空文档集 → ErrDocumentNotFound
	fi.docs = nil
	_, err = repo.Get(fcCtxPlatform, nil, nil)
	assert.ErrorIs(t, err, ErrDocumentNotFound)
}

func TestRepository_GetByID_EmptyID(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)
	_, err := repo.GetByID(fcCtxPlatform, "", nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestRepository_UpdateByID_Guards(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)

	_, err := repo.UpdateByID(fcCtxPlatform, "", map[string]any{"a": 1})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	_, err = repo.UpdateByID(fcCtxPlatform, "1", nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestRepository_DeleteByID_EmptyID(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)
	assert.ErrorIs(t, repo.DeleteByID(fcCtxPlatform, ""), ErrInvalidRequest)
}

func TestRepository_Update_HitsWithoutIdentifier(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	// 命中文档缺主键字段 → 无可更新对象
	fi.docs = []map[string]any{{"title": "no id"}}

	qb := query.NewQueryBuilder()
	_, err := repo.Update(fcCtxPlatform, qb, map[string]any{"status": "x"})
	assert.ErrorIs(t, err, ErrUpdateDocument)
}

func TestRepository_BrowseErrorPropagation(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.browseErr = assert.AnError

	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "open")

	_, _, err := repo.ListWithPaging(fcCtxPlatform, pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	}))
	assert.ErrorIs(t, err, ErrGetDocument)

	_, err = repo.Get(fcCtxPlatform, qb, nil)
	assert.ErrorIs(t, err, ErrGetDocument)

	_, err = repo.Count(fcCtxPlatform, qb)
	assert.ErrorIs(t, err, ErrGetDocument)

	_, err = repo.Exists(fcCtxPlatform, qb)
	assert.ErrorIs(t, err, ErrGetDocument)
}

// ---------- 补齐：写入任务终态错误映射 ----------

func TestRepository_Create_TaskFailed(t *testing.T) {
	svc, _, repo := newFakeRepo[tEntity](t)
	svc.waitTasks[101] = fakeTask(101, meilisearch.TaskStatusFailed, 0)

	_, err := repo.Create(fcCtxPlatform, &tEntity{ID: 1})
	assert.ErrorIs(t, err, ErrTaskFailed)
}

func TestRepository_Create_SubmitFailed(t *testing.T) {
	svc, fi, repo := newFakeRepo[tEntity](t)
	fi.addErr = assert.AnError
	svc.waitTasks[101] = fakeTask(101, meilisearch.TaskStatusSucceeded, 0)

	_, err := repo.Create(fcCtxPlatform, &tEntity{ID: 1})
	assert.ErrorIs(t, err, ErrInsertDocument)
}

func TestRepository_BatchCreate_TaskFailed(t *testing.T) {
	svc, _, repo := newFakeRepo[tEntity](t)
	svc.waitTasks[101] = fakeTask(101, meilisearch.TaskStatusFailed, 0)

	_, err := repo.BatchCreate(fcCtxPlatform, []*tEntity{{ID: 1}, {ID: 2}})
	assert.ErrorIs(t, err, ErrTaskFailed)
}

func TestRepository_Delete_TaskFailed(t *testing.T) {
	svc, _, repo := newFakeRepo[tEntity](t)
	svc.waitTasks[105] = fakeTask(105, meilisearch.TaskStatusFailed, 0)

	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "x")
	_, err := repo.Delete(fcCtxPlatform, qb)
	assert.ErrorIs(t, err, ErrTaskFailed)
}

// ---------- 补齐：WithStructuredFilter 替换 ----------

func TestRepository_WithStructuredFilter_Replacement(t *testing.T) {
	_, _, repo := newFakeRepo[tEntity](t)

	// 默认过滤器下 CONTAINS（带值）报不支持；空值条件先于门控被丢弃不报错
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
					Op:         paginationV1.Operator_CONTAINS,
					ValueOneof: &paginationV1.FilterCondition_Value{Value: "rob"},
				}},
			},
		}
	})
	_, _, err := repo.ListWithPaging(fcCtxPlatform, req)
	assert.ErrorIs(t, err, filter.ErrUnsupportedOperator)

	// 替换为开启实验算子的过滤器后放行
	repo.WithStructuredFilter(filter.NewStructuredFilter().WithExperimentalSubString(true))
	_, _, err = repo.ListWithPaging(fcCtxPlatform, req)
	require.NoError(t, err)
}

// ---------- 补齐：内部辅助函数 ----------

func TestPatchToMap(t *testing.T) {
	// map 直接透传
	m, err := patchToMap(map[string]any{"a": 1})
	require.NoError(t, err)
	assert.Equal(t, 1, m["a"])

	// *map 非 nil
	pm := map[string]any{"b": 2}
	m, err = patchToMap(&pm)
	require.NoError(t, err)
	assert.Equal(t, 2, m["b"])

	// *map nil → ErrInvalidRequest
	var npm *map[string]any
	_, err = patchToMap(npm)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// JSON 字符串
	m, err = patchToMap(`{"c":3}`)
	require.NoError(t, err)
	assert.Equal(t, float64(3), m["c"])

	// 非法 JSON 字符串
	_, err = patchToMap("{bad")
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// JSON 字节
	m, err = patchToMap([]byte(`{"d":4}`))
	require.NoError(t, err)
	assert.Equal(t, float64(4), m["d"])

	// 非法 JSON 字节
	_, err = patchToMap([]byte("[1,2"))
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// struct → JSON 对象
	type patch struct {
		Status string `json:"status"`
	}
	m, err = patchToMap(patch{Status: "archived"})
	require.NoError(t, err)
	assert.Equal(t, "archived", m["status"])

	// 非对象 JSON（数组）→ ErrInvalidRequest
	_, err = patchToMap([]string{"a"})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// nil → ErrInvalidRequest
	_, err = patchToMap(nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestHitIdentifierHelpers(t *testing.T) {
	// hitIdentifierRaw：缺失 / null → false
	_, ok := hitIdentifierRaw(meilisearch.Hit{}, "id")
	assert.False(t, ok)
	_, ok = hitIdentifierRaw(meilisearch.Hit{"id": json.RawMessage("null")}, "id")
	assert.False(t, ok)

	// 数值 / 字符串主键原值透传
	raw, ok := hitIdentifierRaw(meilisearch.Hit{"id": json.RawMessage("7")}, "id")
	require.True(t, ok)
	assert.Equal(t, json.RawMessage("7"), raw)

	raw, ok = hitIdentifierRaw(meilisearch.Hit{"id": json.RawMessage(`"abc"`)}, "id")
	require.True(t, ok)
	assert.Equal(t, json.RawMessage(`"abc"`), raw)

	// rawIdentifierString：数值 / 字符串 / 非法 JSON
	assert.Equal(t, "7", rawIdentifierString(json.RawMessage("7")))
	assert.Equal(t, "7.5", rawIdentifierString(json.RawMessage("7.5")))
	assert.Equal(t, "abc", rawIdentifierString(json.RawMessage(`"abc"`)))
	assert.Equal(t, "!!!", rawIdentifierString(json.RawMessage("!!!")))

	// identifierLiteral：整数字符串按数值，其余按字符串字面量
	assert.Equal(t, json.RawMessage("42"), identifierLiteral("42"))
	assert.Equal(t, json.RawMessage("-7"), identifierLiteral("-7"))
	assert.Equal(t, json.RawMessage(`"abc"`), identifierLiteral("abc"))
	// 溢出 int64 的数字串按字符串处理
	assert.Equal(t, json.RawMessage(`"99999999999999999999"`), identifierLiteral("99999999999999999999"))
}

func TestDecodeHit_Error(t *testing.T) {
	// 字段类型不匹配 → ErrUnmarshalResponse
	hit := meilisearch.Hit{"id": json.RawMessage(`"not-a-number"`)}
	_, err := decodeHit[tEntity](hit)
	assert.ErrorIs(t, err, ErrUnmarshalResponse)
}

// ---------- 补齐：SearchWithPaging 选项与错误路径 ----------

func TestRepository_SearchWithPaging_AllOptions(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		page := uint32(1)
		size := uint32(10)
		r.Page = &page
		r.PageSize = &size
	})

	_, err := repo.SearchWithPaging(fcCtxPlatform, "q", req,
		WithCrop([]string{"body"}, 20, "…"),
		WithMatchingStrategy(meilisearch.All),
		WithAttributesToSearchOn([]string{"title"}),
		WithDistinct("sku"),
		WithRankingScoreThreshold(0.5),
		WithShowRankingScore(),
		WithShowMatchesPosition(),
		WithHighlight(nil, "", ""), // nil attributes 亦安全
	)
	require.NoError(t, err)

	require.NotEmpty(t, fi.searchRequests)
	sr := fi.searchRequests[0]
	assert.Equal(t, []string{"body"}, sr.AttributesToCrop)
	assert.Equal(t, int64(20), sr.CropLength)
	assert.Equal(t, "…", sr.CropMarker)
	assert.Equal(t, meilisearch.All, sr.MatchingStrategy)
	assert.Equal(t, []string{"title"}, sr.AttributesToSearchOn)
	assert.Equal(t, "sku", sr.Distinct)
	assert.InDelta(t, 0.5, sr.RankingScoreThreshold, 1e-9)
	assert.True(t, sr.ShowRankingScore)
	assert.True(t, sr.ShowMatchesPosition)
}

func TestRepository_SearchWithPaging_FacetDecode(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.searchResp = &meilisearch.SearchResponse{
		Hits:              nil,
		TotalHits:         0,
		FacetDistribution: json.RawMessage(`{"status":{"open":3,"closed":1}}`),
		FacetStats:        json.RawMessage(`{"price":{"min":1,"max":9}}`),
	}

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		page := uint32(1)
		size := uint32(10)
		r.Page = &page
		r.PageSize = &size
	})

	res, err := repo.SearchWithPaging(fcCtxPlatform, "q", req, WithFacets("status"))
	require.NoError(t, err)

	// page 模式：即使 TotalHits 为 0 也标记精确
	assert.Equal(t, int64(0), res.Total)
	assert.True(t, res.TotalIsExact)
	assert.Empty(t, res.Items)

	assert.Equal(t, map[string]map[string]int64{
		"status": {"open": 3, "closed": 1},
	}, res.FacetDistribution)
	require.NotNil(t, res.FacetStats)

	// RawHits / Response 透传
	require.NotNil(t, res.Response)
	assert.Empty(t, res.RawHits)
}

func TestRepository_SearchWithPaging_OffsetModeZeroHits(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.searchResp = &meilisearch.SearchResponse{Hits: nil, EstimatedTotalHits: 0}

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})

	res, err := repo.SearchWithPaging(fcCtxPlatform, "q", req)
	require.NoError(t, err)
	assert.Equal(t, int64(0), res.Total)
	assert.False(t, res.TotalIsExact)
}

func TestRepository_SearchWithPaging_SearchError(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.searchErr = assert.AnError

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})
	_, err := repo.SearchWithPaging(fcCtxPlatform, "q", req)
	assert.ErrorIs(t, err, ErrSearchDocument)
}

func TestRepository_SearchWithPaging_HitDecodeError(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.searchResp = &meilisearch.SearchResponse{
		Hits:               meilisearch.Hits{{"id": json.RawMessage(`"bad"`)}},
		EstimatedTotalHits: 1,
	}

	req := pagingReq(func(r *paginationV1.PagingRequest) {
		off := uint64(0)
		lim := uint32(10)
		r.Offset = &off
		r.Limit = &lim
	})
	_, err := repo.SearchWithPaging(fcCtxPlatform, "q", req)
	assert.ErrorIs(t, err, ErrUnmarshalResponse)
}

func TestRepository_SearchWithPaging_TenantMismatchFailClosed(t *testing.T) {
	_, fi, repo := newFakeRepo[tEntity](t)
	fi.docs = docsOf(t, []tEntity{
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
	_, err := repo.SearchWithPaging(fcCtx7, "电梯", req)
	assert.ErrorIs(t, err, errTenantMismatch)
}
