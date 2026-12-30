package chroma

// Client 守卫与集成测试。
//
// 离线部分覆盖 nil/非法入参守卫与错误映射；
// 集成部分（TestIntegration_*）需 KRATOS_IT=1 且本地 Chroma 可用
//（默认 http://127.0.0.1:8000，可用 CHROMA_HTTP_ADDR / CHROMA_API_KEY 覆盖）。

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-utils/mapper"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/chroma/mixin"
	"github.com/tx7do/go-crud/vector"
	"github.com/tx7do/go-crud/viewer"
)

func TestNewClientDefaults(t *testing.T) {
	c, err := NewClient()
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Equal(t, DefaultHost, c.host)
	assert.Equal(t, DefaultTenant, c.tenant)
	assert.Equal(t, DefaultDatabase, c.database)
}

func TestNewClientInjected(t *testing.T) {
	svc := &fakeClient{coll: &fakeCollection{}, collExists: true}
	c, err := NewClient(WithChromaClient(svc), WithHost("http://ignored:8000"))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Same(t, svc, c.cli)
	assert.True(t, c.CheckConnect())
}

func TestClient_Guards(t *testing.T) {
	var nilClient *Client
	ctx := context.Background()

	assert.ErrorIs(t, nilClient.guardService(), ErrClientNotInitialized)
	assert.False(t, nilClient.CheckConnect())
	_, err := nilClient.Version(ctx)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.HasCollection(ctx, "coll")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.EnsureCollection(ctx, "coll", 0, vector.MetricCosine, nil), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.DeleteCollection(ctx, "coll"), ErrClientNotInitialized)
	_, err = nilClient.CountDocuments(ctx, "coll")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.UpsertDocuments(ctx, "coll", nil), ErrClientNotInitialized)
	_, err = nilClient.GetDocuments(ctx, "coll", nil, nil, nil, 0, 0)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.UpdateDocuments(ctx, "coll", nil), ErrClientNotInitialized)
	_, err = nilClient.DeleteByFilter(ctx, "coll", chroma.EqString("k", "v"), nil)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.DeleteByIDs(ctx, "coll", []string{"1"}), ErrClientNotInitialized)
	_, err = nilClient.QueryByVectors(ctx, "coll", [][]float32{{1}}, 0, nil, nil)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
}

func TestClient_InvalidArgs(t *testing.T) {
	svc := &fakeClient{coll: &fakeCollection{}, collExists: true}
	c, err := NewClient(WithChromaClient(svc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	ctx := context.Background()

	_, err = c.HasCollection(ctx, "")
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.ErrorIs(t, c.CreateCollection(ctx, "", 0, vector.MetricCosine, nil), ErrInvalidRequest)
	assert.ErrorIs(t, c.DeleteCollection(ctx, ""), ErrInvalidRequest)
	_, err = c.CountDocuments(ctx, "")
	assert.ErrorIs(t, err, ErrInvalidRequest)
	_, err = c.QueryByVectors(ctx, "coll", nil, 0, nil, nil)
	assert.ErrorIs(t, err, ErrInvalidVectorQuery)
	_, err = c.DeleteByFilter(ctx, "coll", nil, nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.ErrorIs(t, c.DeleteByIDs(ctx, "coll", nil), ErrInvalidRequest)
}

func TestWrapError_Heuristics(t *testing.T) {
	got := wrapError(errFakeNotFound, ErrRequestFailed)
	assert.ErrorIs(t, got, ErrIndexNotFound)

	got = wrapError(&fakeExistsError{}, ErrCreateIndex)
	assert.ErrorIs(t, got, ErrIndexAlreadyExists)

	// 非 NotFound 文本 → fallback
	got = wrapError(assert.AnError, ErrRequestFailed)
	assert.ErrorIs(t, got, ErrRequestFailed)

	assert.NoError(t, wrapError(nil, ErrRequestFailed))
}

func TestNilClose(t *testing.T) {
	var nilClient *Client
	nilClient.Close() // 不 panic
}

type fakeExistsError struct{}

func (e *fakeExistsError) Error() string { return "collection already exists" }

// ---------- 集成测试（KRATOS_IT 门禁） ----------

// requireService 集成门禁：KRATOS_IT=1 且本地 Chroma 可达才执行。
func requireService(t *testing.T) *Client {
	t.Helper()
	if os.Getenv("KRATOS_IT") == "" || testing.Short() {
		t.Skip("integration test disabled; set KRATOS_IT=1 to enable")
	}
	host := os.Getenv("CHROMA_HTTP_ADDR")
	if host == "" {
		host = DefaultHost
	}
	apiKey := os.Getenv("CHROMA_API_KEY")

	c, err := NewClient(WithHost(host), WithAPIKey(apiKey))
	require.NoError(t, err)
	require.True(t, c.CheckConnect(), "chroma not reachable at %s", host)
	t.Cleanup(c.Close)
	return c
}

func TestIntegration_CollectionLifecycle(t *testing.T) {
	c := requireService(t)
	ctx := context.Background()

	name := "go_crud_it_lifecycle"
	require.NoError(t, c.DeleteCollection(ctx, name)) // 幂等清理

	require.NoError(t, c.EnsureCollection(ctx, name, 3, vector.MetricCosine, nil))
	exists, err := c.HasCollection(ctx, name)
	require.NoError(t, err)
	assert.True(t, exists)

	// 幂等 Ensure
	require.NoError(t, c.EnsureCollection(ctx, name, 3, vector.MetricCosine, nil))

	require.NoError(t, c.DeleteCollection(ctx, name))
	exists, err = c.HasCollection(ctx, name)
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestIntegration_DocumentCRUDAndVectorSearch(t *testing.T) {
	c := requireService(t)
	ctx := context.Background()

	name := "go_crud_it_crud"
	require.NoError(t, c.DeleteCollection(ctx, name))
	require.NoError(t, c.EnsureCollection(ctx, name, 3, vector.MetricCosine, nil))

	strMapper := mapper.NewCopierMapper[cEntity, cEntity]()
	repo := NewRepository[cEntity, cEntity](c, name, vector.MetricCosine, strMapper, nil)

	// 写入（upsert）
	tenantCtx := viewer.WithContext(ctx, testEnforceViewer{tid: 7})
	dtos, err := repo.BatchCreate(tenantCtx, []*cEntity{
		{ID: "1", Title: "one", Status: "open", Document: "hello world", Emb: []float32{1, 0, 0}, TenantID: mixin.TenantID{TenantID: 7}},
		{ID: "2", Title: "two", Status: "closed", Document: "hello chroma", Emb: []float32{0, 1, 0}, TenantID: mixin.TenantID{TenantID: 7}},
	})
	require.NoError(t, err)
	require.Len(t, dtos, 2)

	// 直读（租户视图）
	got, err := repo.GetByID(tenantCtx, "1")
	require.NoError(t, err)
	assert.Equal(t, "one", got.Title)
	assert.Equal(t, "hello world", got.Document)

	// 不存在（异租户 → 同样未找到）
	_, err = repo.GetByID(tenantCtx, "404")
	assert.ErrorIs(t, err, ErrDocumentNotFound)

	// 计数
	count, err := repo.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(2), count)

	// 列表（过滤；租户视图）
	items, _, err := repo.List(viewer.WithContext(ctx, testEnforceViewer{tid: 7}), &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			eqCond("status", paginationV1.Operator_EQ, "open"),
		},
	}, 10, 0)
	require.NoError(t, err)
	assert.Len(t, items, 1)

	// 向量检索（租户视图）
	res, err := repo.SearchByVector(tenantCtx, &vector.Query{Vector: []float32{1, 0, 0}, TopK: 2})
	require.NoError(t, err)
	require.Len(t, res.Hits, 2)
	assert.Equal(t, "one", res.Hits[0].Value.Title) // 与查询向量同向，距离最小

	// 按过滤更新
	updated, err := repo.UpdateByFilter(tenantCtx, &paginationV1.FilterExpr{
		Type: paginationV1.ExprType_AND,
		Conditions: []*paginationV1.FilterCondition{
			eqCond("status", paginationV1.Operator_EQ, "open"),
		},
	}, map[string]any{"status": "archived"})
	require.NoError(t, err)
	require.Len(t, updated, 1)
	assert.Equal(t, "archived", updated[0].Status)

	// 按主键删除
	require.NoError(t, repo.DeleteByID(ctx, "1"))
	_, err = repo.GetByID(ctx, "1")
	assert.ErrorIs(t, err, ErrDocumentNotFound)

	require.NoError(t, c.DeleteCollection(ctx, name))
}

func TestIntegration_RepositoryTenantFlow(t *testing.T) {
	c := requireService(t)
	ctx := context.Background()

	name := "go_crud_it_tenant"
	require.NoError(t, c.DeleteCollection(ctx, name))
	require.NoError(t, c.EnsureCollection(ctx, name, 3, vector.MetricCosine, nil))

	strMapper := mapper.NewCopierMapper[cEntity, cEntity]()
	repo := NewRepository[cEntity, cEntity](c, name, vector.MetricCosine, strMapper, nil)

	// 租户业务视图：强制覆盖 tenant_id = 7
	created, err := repo.Create(viewer.WithContext(ctx, testEnforceViewer{tid: 7}),
		&cEntity{ID: "1", Title: "scoped", Emb: []float32{1, 1, 1}})
	require.NoError(t, err)
	require.NotNil(t, created)

	// 同租户可读
	got, err := repo.GetByID(viewer.WithContext(ctx, testEnforceViewer{tid: 7}), "1")
	require.NoError(t, err)
	assert.Equal(t, "scoped", got.Title)

	// 异租户 → 未找到（无存在性泄露）
	_, err = repo.GetByID(viewer.WithContext(ctx, testEnforceViewer{tid: 9}), "1")
	assert.ErrorIs(t, err, ErrDocumentNotFound)

	// 删除
	require.NoError(t, repo.DeleteByID(ctx, "1"))
	require.NoError(t, c.DeleteCollection(ctx, name))
}
