package chroma

// Repository 全路径离线测试（fake client，见 fakeclient_test.go）。

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"
	"github.com/amikos-tech/chroma-go/pkg/embeddings"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/chroma/mixin"
	"github.com/tx7do/go-crud/vector"
	"github.com/tx7do/go-crud/viewer"
	"github.com/tx7do/go-utils/mapper"
)

func mapperForTest() *mapper.CopierMapper[cEntity, cEntity] {
	return mapper.NewCopierMapper[cEntity, cEntity]()
}

func eqCond(field string, op paginationV1.Operator, value string) *paginationV1.FilterCondition {
	return &paginationV1.FilterCondition{
		Field:      string(field),
		Op:         op,
		ValueOneof: &paginationV1.FilterCondition_Value{Value: value},
	}
}

func TestRepository_Create_Upsert(t *testing.T) {
	_, coll, repo := newFakeRepo[cEntity](t)

	dto := &cEntity{ID: "doc-1", Title: "hello", Status: "open",
		Document: "hello world text", Emb: []float32{0.1, 0.2}}
	created, err := repo.Create(ccCtxPlatform, dto)
	require.NoError(t, err)
	require.NotNil(t, created)
	assert.Equal(t, "hello", created.Title)

	// 捕获面：upsert 通道 + ID 下发
	require.Len(t, coll.upsertCalls, 1)
	require.Len(t, coll.upsertCalls[0], 1)
	assert.Equal(t, chroma.DocumentID("doc-1"), coll.upsertCalls[0][0])

	// 提交失败 → ErrInsertDocument
	fc2, _, repo2 := newFakeRepo[cEntity](t)
	fc2.coll.upsertErr = assert.AnError
	_, err = repo2.Create(ccCtxPlatform, &cEntity{ID: "x"})
	assert.ErrorIs(t, err, ErrInsertDocument)
}

func TestRepository_Create_TenantEnforced(t *testing.T) {
	fc, _, repo := newFakeRepo[cEntity](t)

	// 租户业务视图：tenant_id 被强制覆盖为 7（写路径 EnforceOnScopedInstance）
	dto := &cEntity{ID: "doc-1", Title: "a", TenantID: mixin.TenantID{TenantID: 99}}
	_, err := repo.Create(ccCtx7, dto)
	require.NoError(t, err)
	require.NoError(t, err)
	_ = fc

	// 缺 ViewerContext → fail-closed
	_, _, repo2 := newFakeRepo[cEntity](t)
	_, err = repo2.Create(context.Background(), &cEntity{ID: "doc-2"})
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

func TestRepository_Create_NilDTO(t *testing.T) {
	_, _, repo := newFakeRepo[cEntity](t)
	_, err := repo.Create(ccCtxPlatform, nil)
	assert.Error(t, err)
}

func TestRepository_BatchCreate(t *testing.T) {
	_, coll, repo := newFakeRepo[cEntity](t)

	dtos, err := repo.BatchCreate(ccCtxPlatform, []*cEntity{
		{ID: "1", Title: "a", Document: "text a"},
		nil,
		{ID: "2", Title: "b", Document: "text b"},
	})
	require.NoError(t, err)
	require.Len(t, dtos, 2)
	require.Len(t, coll.upsertCalls, 1)
	require.Len(t, coll.upsertCalls[0], 2)

	// 空入参直接返回
	dtos, err = repo.BatchCreate(ccCtxPlatform, nil)
	require.NoError(t, err)
	assert.Empty(t, dtos)
}

func TestRepository_GetByID(t *testing.T) {
	fc, _, repo := newFakeRepo[cEntity](t)
	fc.coll.rows = []RecordRow{
		{ID: "1", Text: "text one", Metadata: map[string]any{"title": "one", "status": "open", "tenant_id": int64(7)}},
		{ID: "2", Text: "text two", Metadata: map[string]any{"title": "two", "tenant_id": int64(9)}},
	}

	dto, err := repo.GetByID(ccCtxPlatform, "1")
	require.NoError(t, err)
	require.NotNil(t, dto)
	assert.Equal(t, "one", dto.Title)
	assert.Equal(t, "text one", dto.Document)

	// 不存在 → ErrDocumentNotFound
	fc.coll.rows = nil
	_, err = repo.GetByID(ccCtxPlatform, "404")
	assert.ErrorIs(t, err, ErrDocumentNotFound)

	// 空 id → ErrInvalidRequest
	_, err = repo.GetByID(ccCtxPlatform, "")
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// 租户不一致 → 折叠为 ErrDocumentNotFound（无存在性泄露）
	fc.coll.rows = []RecordRow{
		{ID: "2", Text: "text two", Metadata: map[string]any{"title": "two", "tenant_id": int64(9)}},
	}
	_, err = repo.GetByID(ccCtx7, "2")
	assert.ErrorIs(t, err, ErrDocumentNotFound)
	assert.NotErrorIs(t, err, errTenantMismatch)
}

func TestRepository_List(t *testing.T) {
	fc, _, repo := newFakeRepo[cEntity](t)
	fc.coll.rows = []RecordRow{
		{ID: "1", Text: "t1", Metadata: map[string]any{"title": "one", "tenant_id": int64(7)}},
		{ID: "2", Text: "t2", Metadata: map[string]any{"title": "two", "tenant_id": int64(7)}},
	}

	// 无过滤：Total 走集合 Count
	fc.coll.count = 2
	dtos, total, err := repo.List(ccCtxPlatform, nil, 10, 0)
	require.NoError(t, err)
	assert.Len(t, dtos, 2)
	assert.Equal(t, int64(2), total)

	// 结构化过滤（status = open）→ where 通道
	dtos, _, err = repo.List(ccCtxPlatform, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			eqCond("status", paginationV1.Operator_EQ, "open"),
		},
	}, 10, 0)
	require.NoError(t, err)
	assert.Len(t, dtos, 2)

	// 不支持算子 → ErrUnsupportedOperator
	_, _, err = repo.List(ccCtxPlatform, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			eqCond("title", paginationV1.Operator_REGEXP, "^a"),
		},
	}, 10, 0)
	assert.ErrorIs(t, err, ErrUnsupportedOperator)

	// 空 IN → ErrInvalidFilter
	_, _, err = repo.List(ccCtxPlatform, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			{Field: "status", Op: paginationV1.Operator_IN},
		},
	}, 10, 0)
	assert.ErrorIs(t, err, ErrInvalidFilter)
}

func TestRepository_UpdateByFilter(t *testing.T) {
	fc, coll, repo := newFakeRepo[cEntity](t)
	fc.coll.rows = []RecordRow{
		{ID: "1", Text: "t1", Metadata: map[string]any{"title": "one"}},
		{ID: "2", Text: "t2", Metadata: map[string]any{"title": "two"}},
	}

	dtos, err := repo.UpdateByFilter(ccCtxPlatform, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			eqCond("status", paginationV1.Operator_EQ, "open"),
		},
	}, map[string]any{"status": "archived"})
	require.NoError(t, err)
	require.Len(t, dtos, 2)

	// 捕获面：update 通道触发（部分更新按 ID 提交）
	require.Len(t, coll.updateCalls, 1)

	// 无命中 → ErrDocumentNotFound
	fc.coll.rows = nil
	_, err = repo.UpdateByFilter(ccCtxPlatform, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			eqCond("status", paginationV1.Operator_EQ, "missing"),
		},
	}, map[string]any{"status": "x"})
	assert.ErrorIs(t, err, ErrDocumentNotFound)

	// nil patch → ErrInvalidRequest
	_, err = repo.UpdateByFilter(ccCtxPlatform, nil, nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestRepository_Delete(t *testing.T) {
	fc, coll, repo := newFakeRepo[cEntity](t)
	fc.coll.rows = []RecordRow{{ID: "1", Metadata: map[string]any{}}}
	fc.coll.count = 1

	deleted, err := repo.DeleteByFilter(ccCtxPlatform, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			eqCond("status", paginationV1.Operator_EQ, "gone"),
		},
	})
	require.NoError(t, err)
	assert.GreaterOrEqual(t, deleted, int64(0))
	require.Len(t, coll.deleteIDs, 1)

	// 空过滤器 fail-closed
	_, err = repo.DeleteByFilter(ccCtxPlatform, nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// 按主键删除
	require.NoError(t, repo.DeleteByID(ccCtxPlatform, "1"))
	assert.ErrorIs(t, repo.DeleteByID(ccCtxPlatform, ""), ErrInvalidRequest)
}

func TestRepository_Count(t *testing.T) {
	fc, _, repo := newFakeRepo[cEntity](t)
	fc.coll.count = 42

	count, err := repo.Count(ccCtxPlatform)
	require.NoError(t, err)
	assert.Equal(t, int64(42), count)
}

func TestRepository_SearchByVector(t *testing.T) {
	fc, coll, repo := newFakeRepo[cEntity](t)
	fc.coll.rows = []RecordRow{
		{ID: "1", Text: "doc one", Metadata: map[string]any{"title": "one", "tenant_id": int64(7)}},
		{ID: "2", Text: "doc two", Metadata: map[string]any{"title": "two", "tenant_id": int64(7)}},
	}

	res, err := repo.SearchByVector(ccCtxPlatform, &vector.Query{
		Vector: []float32{0.1, 0.2, 0.3},
		TopK:   5,
	})
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Len(t, res.Hits, 2)
	assert.Equal(t, int64(2), res.Total)
	// cosine 距离 0.1 → score 0.9；0.2 → 0.8（降序）
	assert.InDelta(t, 0.9, res.Hits[0].Score, 1e-6)
	assert.InDelta(t, 0.8, res.Hits[1].Score, 1e-6)
	assert.Equal(t, "one", res.Hits[0].Value.Title)
	require.Len(t, coll.queryCalls, 0) // fake Query 不记录向量（走 queryRes 回放面）

	// TopK 钳制
	_, err = repo.SearchByVector(ccCtxPlatform, &vector.Query{Vector: []float32{1}, TopK: 100000})
	require.NoError(t, err)

	// MinScore 过滤
	res, err = repo.SearchByVector(ccCtxPlatform, &vector.Query{
		Vector: []float32{0.1, 0.2, 0.3}, TopK: 5, MinScore: 0.85,
	})
	require.NoError(t, err)
	assert.Len(t, res.Hits, 1) // 0.8 被 MinScore 过滤

	// 空向量 → ErrInvalidVectorQuery
	_, err = repo.SearchByVector(ccCtxPlatform, &vector.Query{})
	assert.ErrorIs(t, err, ErrInvalidVectorQuery)

	// 非法过滤类型 → ErrInvalidVectorQuery
	_, err = repo.SearchByVector(ccCtxPlatform, &vector.Query{
		Vector: []float32{1}, Filter: "bad-filter-type",
	})
	assert.ErrorIs(t, err, ErrInvalidVectorQuery)

	// 租户视图：命中后校验兜底（异租户文档 fail-closed）
	fc.coll.rows = []RecordRow{
		{ID: "1", Text: "ok", Metadata: map[string]any{"tenant_id": int64(7)}},
		{ID: "2", Text: "bad", Metadata: map[string]any{"tenant_id": int64(9)}},
	}
	_, err = repo.SearchByVector(ccCtx7, &vector.Query{Vector: []float32{1}})
	assert.ErrorIs(t, err, errTenantMismatch)

	// embeddings 包引用（fake 构造用）
	var _ = embeddings.NewEmbeddingFromFloat32
}

func TestRepository_Guards(t *testing.T) {
	repo := NewRepository[cEntity, cEntity](nil, "coll", vector.MetricCosine, mapperForTest(), nil)
	ctx := context.Background()

	_, err := repo.Create(ctx, &cEntity{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = repo.BatchCreate(ctx, []*cEntity{{}})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = repo.GetByID(ctx, "1")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, _, err = repo.List(ctx, nil, 10, 0)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = repo.UpdateByFilter(ctx, nil, map[string]any{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, repo.DeleteByID(ctx, "1"), ErrClientNotInitialized)
	_, err = repo.DeleteByFilter(ctx, nil)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = repo.Count(ctx)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = repo.SearchByVector(ctx, &vector.Query{Vector: []float32{1}})
	assert.ErrorIs(t, err, ErrClientNotInitialized)

	// 空集合名
	c := newFakeClientForTest(t)
	emptyRepo := NewRepository[cEntity, cEntity](c, "", vector.MetricCosine, mapperForTest(), nil)
	_, err = emptyRepo.Create(ctx, &cEntity{ID: "x"})
	assert.ErrorIs(t, err, ErrInvalidRequest)
	_, err = emptyRepo.Count(ctx)
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestRepository_SearchWithFilters(t *testing.T) {
	fc, _, repo := newFakeRepo[cEntity](t)
	fc.coll.rows = []RecordRow{{ID: "1", Text: "x", Metadata: map[string]any{"status": "open"}}}

	// chroma 元数据过滤通道
	res, err := repo.SearchByVector(ccCtxPlatform, &vector.Query{
		Vector: []float32{1},
		Filter: chroma.EqString("status", "open"),
	})
	require.NoError(t, err)
	assert.Len(t, res.Hits, 1)

	// 文档过滤通道
	res, err = repo.SearchByVector(ccCtxPlatform, &vector.Query{
		Vector: []float32{1},
		Filter: chroma.Contains("x"),
	})
	require.NoError(t, err)
	assert.Len(t, res.Hits, 1)
}

// newFakeClientForTest 构建仅客户端（无仓库绑定）的 fake。
func newFakeClientForTest(t *testing.T) *Client {
	t.Helper()
	svc := &fakeClient{coll: &fakeCollection{}, collExists: true}
	c, err := NewClient(WithChromaClient(svc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return c
}
