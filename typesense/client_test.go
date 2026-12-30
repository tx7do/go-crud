package typesense

// Client 守卫与集成测试。
//
// 离线部分覆盖 nil/非法入参守卫与错误映射；
// 集成部分（TestIntegration_*）需 KRATOS_IT=1 且本地 Typesense 可用
//（默认 http://127.0.0.1:8108，可用 TYPESENSE_HTTP_ADDR / TYPESENSE_API_KEY 覆盖）。

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	sdk "github.com/typesense/typesense-go/v4/typesense"
	api "github.com/typesense/typesense-go/v4/typesense/api"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/typesense/mixin"
	"github.com/tx7do/go-utils/mapper"

	"github.com/tx7do/go-crud/viewer"
)

func TestNewClientDefaults(t *testing.T) {
	c, err := NewClient()
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Equal(t, DefaultHost, c.host)
	assert.NotNil(t, c.cli)
}

func TestNewClientInjectedAPIClient(t *testing.T) {
	fc := &fakeAPIClient{}
	c, err := NewClient(WithAPIClient(fc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	require.NotNil(t, c.cli)
	assert.True(t, c.CheckConnect()) // fake Health 始终可用
}

func TestClient_Guards(t *testing.T) {
	var nilClient *Client
	ctx := context.Background()

	assert.ErrorIs(t, nilClient.guardService(), ErrClientNotInitialized)
	assert.False(t, nilClient.CheckConnect())
	_, err := nilClient.Search(ctx, "coll", &api.SearchCollectionParams{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.UpsertDocument(ctx, "coll", map[string]any{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.CreateDocument(ctx, "coll", map[string]any{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.BatchUpsertDocuments(ctx, "coll", []any{map[string]any{}}, 0)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.GetDocument(ctx, "coll", "1", &tEntity{}), ErrClientNotInitialized)
	_, err = nilClient.UpdateDocument(ctx, "coll", "1", map[string]any{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.UpdateByFilter(ctx, "coll", "id:!=0", map[string]any{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.DeleteDocument(ctx, "coll", "1"), ErrClientNotInitialized)
	_, err = nilClient.DeleteByFilter(ctx, "coll", "id:!=0")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.CreateCollection(ctx, nil), ErrClientNotInitialized)
	_, err = nilClient.HasCollection(ctx, "coll")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.EnsureCollection(ctx, nil), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.DeleteCollection(ctx, "coll"), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.UpdateCollectionSchema(ctx, "coll", nil), ErrClientNotInitialized)
	_, err = nilClient.CollectionDocumentsCount(ctx, "coll")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
}

func TestClient_InvalidArgs(t *testing.T) {
	fc := &fakeAPIClient{}
	c, err := NewClient(WithAPIClient(fc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	ctx := context.Background()

	_, err = c.Search(ctx, "", &api.SearchCollectionParams{})
	assert.ErrorIs(t, err, ErrInvalidRequest)
	_, err = c.Search(ctx, "coll", nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
	_, err = c.UpsertDocument(ctx, "", map[string]any{})
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.ErrorIs(t, c.GetDocument(ctx, "coll", "", &tEntity{}), ErrInvalidRequest)
	assert.ErrorIs(t, c.GetDocument(ctx, "coll", "1", nil), ErrInvalidRequest)
	_, err = c.UpdateDocument(ctx, "coll", "", map[string]any{})
	assert.ErrorIs(t, err, ErrInvalidRequest)
	_, err = c.UpdateByFilter(ctx, "coll", "", map[string]any{})
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.ErrorIs(t, c.DeleteDocument(ctx, "coll", ""), ErrInvalidRequest)
	_, err = c.DeleteByFilter(ctx, "coll", "")
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.ErrorIs(t, c.CreateCollection(ctx, &CollectionSchema{Name: "x"}), ErrInvalidRequest) // 无字段
	_, err = c.HasCollection(ctx, "")
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.ErrorIs(t, c.DeleteCollection(ctx, ""), ErrInvalidRequest)
}

func TestWrapError_Mapping(t *testing.T) {
	// 404 → fallbackNotFound
	notFound := &sdk.HTTPError{Status: 404, Body: []byte(`{"message":"Not Found"}`)}
	got := wrapError(notFound, ErrGetDocument, ErrDocumentNotFound)
	assert.ErrorIs(t, got, ErrDocumentNotFound)

	// 409 → ErrDocumentConflict
	conflict := &sdk.HTTPError{Status: 409, Body: []byte(`{"message":"already exists"}`)}
	got = wrapError(conflict, ErrInsertDocument, ErrIndexNotFound)
	assert.ErrorIs(t, got, ErrDocumentConflict)

	// 400 → ErrInvalidFilter
	badRequest := &sdk.HTTPError{Status: 400, Body: []byte(`{"message":"bad filter"}`)}
	got = wrapError(badRequest, ErrSearchDocument, ErrIndexNotFound)
	assert.ErrorIs(t, got, ErrInvalidFilter)

	// 非 SDK 错误 → fallback 包裹（errors.Is 可命中）
	got = wrapError(assert.AnError, ErrRequestFailed, nil)
	assert.ErrorIs(t, got, ErrRequestFailed)

	// nil → nil
	assert.NoError(t, wrapError(nil, ErrRequestFailed, nil))
}

func TestHTTPErrormessage(t *testing.T) {
	assert.Contains(t, httpErrorMessage(&sdk.HTTPError{Status: 500, Body: []byte(`{"message":"boom"}`)}), "boom")
	assert.Contains(t, httpErrorMessage(&sdk.HTTPError{Status: 500, Body: []byte(`raw body`)}), "raw body")
	assert.Contains(t, httpErrorMessage(&sdk.HTTPError{Status: 500}), "http status 500")
	assert.Equal(t, "unknown error", httpErrorMessage(nil))
	assert.True(t, isNotFoundErr(&sdk.HTTPError{Status: 404}))
	assert.False(t, isNotFoundErr(&sdk.HTTPError{Status: 500}))
}

func TestNilClose(t *testing.T) {
	var nilClient *Client
	nilClient.Close() // 不 panic
}

// ---------- 集成测试（KRATOS_IT 门禁） ----------

// requireService 集成门禁：KRATOS_IT=1 且本地 Typesense 可达才执行。
func requireService(t *testing.T) *Client {
	t.Helper()
	if os.Getenv("KRATOS_IT") == "" || testing.Short() {
		t.Skip("integration test disabled; set KRATOS_IT=1 to enable")
	}
	host := os.Getenv("TYPESENSE_HTTP_ADDR")
	if host == "" {
		host = DefaultHost
	}
	apiKey := os.Getenv("TYPESENSE_API_KEY")

	c, err := NewClient(WithHost(host), WithAPIKey(apiKey))
	require.NoError(t, err)
	require.True(t, c.CheckConnect(), "typesense not reachable at %s", host)
	t.Cleanup(c.Close)
	return c
}

func TestIntegration_CollectionLifecycle(t *testing.T) {
	c := requireService(t)
	ctx := context.Background()

	name := "go_crud_it_lifecycle"
	require.NoError(t, c.DeleteCollection(ctx, name)) // 清理残留（不存在时服务端 404 → 容错）

	schema := &CollectionSchema{
		Name: name,
		Fields: []*Field{
			NewField("id", FieldTypeString).Sortable(),
			NewField("title", FieldTypeString),
		},
	}
	require.NoError(t, c.CreateCollection(ctx, schema))

	exists, err := c.HasCollection(ctx, name)
	require.NoError(t, err)
	assert.True(t, exists)

	// 重复创建 → ErrIndexAlreadyExists
	err = c.CreateCollection(ctx, schema)
	assert.ErrorIs(t, err, ErrIndexAlreadyExists)

	// schema 扩展
	require.NoError(t, c.UpdateCollectionSchema(ctx, name, []*Field{
		NewField("status", FieldTypeString).Optional().Facet(),
	}))

	require.NoError(t, c.DeleteCollection(ctx, name))
	exists, err = c.HasCollection(ctx, name)
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestIntegration_DocumentCRUDAndSearch(t *testing.T) {
	c := requireService(t)
	ctx := context.Background()

	name := "go_crud_it_crud"
	require.NoError(t, c.DeleteCollection(ctx, name))
	require.NoError(t, c.CreateCollection(ctx, &CollectionSchema{
		Name: name,
		Fields: []*Field{
			NewField("title", FieldTypeString),
			NewField("status", FieldTypeString).Optional().Facet(),
		},
	}))

	// 写入（同步语义；id 为 Typesense 保留字符串主键）
	_, err := c.UpsertDocument(ctx, name, map[string]any{
		"id": "1", "title": "hello world", "status": "open",
	})
	require.NoError(t, err)
	_, err = c.CreateDocument(ctx, name, map[string]any{"id": "2", "title": "hello typesense", "status": "closed"})
	require.NoError(t, err)

	// 读取
	var doc struct {
		ID    string `json:"id"`
		Title string `json:"title"`
	}
	require.NoError(t, c.GetDocument(ctx, name, "1", &doc))
	assert.Equal(t, "hello world", doc.Title)
	assert.ErrorIs(t, c.GetDocument(ctx, name, "404", &doc), ErrDocumentNotFound)

	// 检索（q + query_by + 过滤）
	res, err := c.Search(ctx, name, &api.SearchCollectionParams{
		Q:        strPtr("hello"),
		QueryBy:  strPtr("title"),
		FilterBy: strPtr("status:=open"),
	})
	require.NoError(t, err)
	require.NotNil(t, res.Found)
	assert.Equal(t, 1, *res.Found)

	// 按过滤更新（服务端原子）
	updated, err := c.UpdateByFilter(ctx, name, "status:=open", map[string]any{"status": "archived"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), updated)

	// 批量导入
	_, err = c.BatchUpsertDocuments(ctx, name, []any{
		map[string]any{"id": "3", "title": "batch one"},
		map[string]any{"id": "4", "title": "batch two"},
	}, 0)
	require.NoError(t, err)

	// 按过滤删除
	deleted, err := c.DeleteByFilter(ctx, name, "id:=[3, 4]")
	require.NoError(t, err)
	assert.Equal(t, int64(2), deleted)

	require.NoError(t, c.DeleteCollection(ctx, name))
}

// tsStrEntity 字符串主键实体（Typesense 的 id 保留字段为字符串类型）。
type tsStrEntity struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	mixin.TenantID
}

func TestIntegration_RepositoryTenantFlow(t *testing.T) {
	c := requireService(t)
	ctx := context.Background()

	name := "go_crud_it_tenant"
	require.NoError(t, c.DeleteCollection(ctx, name))
	require.NoError(t, c.CreateCollection(ctx, &CollectionSchema{
		Name: name,
		Fields: []*Field{
			NewField("title", FieldTypeString),
			TenantIDField(),
		},
	}))

	strMapper := mapper.NewCopierMapper[tsStrEntity, tsStrEntity]()
	repo := NewRepository[tsStrEntity, tsStrEntity](c, name, strMapper, nil).WithQueryBy("title")

	// 租户业务视图：强制覆盖 tenant_id = 7
	created, err := repo.Create(viewer.WithContext(ctx, testEnforceViewer{tid: 7}),
		&tsStrEntity{ID: "1", Title: "scoped"})
	require.NoError(t, err)
	require.NotNil(t, created)

	// 同租户可读
	got, err := repo.GetByID(viewer.WithContext(ctx, testEnforceViewer{tid: 7}), "1", nil)
	require.NoError(t, err)
	assert.Equal(t, "scoped", got.Title)

	// 异租户 → 未找到（无存在性泄露）
	_, err = repo.GetByID(viewer.WithContext(ctx, testEnforceViewer{tid: 9}), "1", nil)
	assert.ErrorIs(t, err, ErrDocumentNotFound)

	// 租户列表过滤
	off := uint64(0)
	lim := uint32(10)
	items, total, err := repo.ListWithPaging(viewer.WithContext(ctx, testEnforceViewer{tid: 7}),
		&paginationV1.PagingRequest{Offset: &off, Limit: &lim})
	require.NoError(t, err)
	assert.Len(t, items, 1)
	assert.Equal(t, int64(1), total)

	// 异租户列表 → 空
	items, _, err = repo.ListWithPaging(viewer.WithContext(ctx, testEnforceViewer{tid: 9}),
		&paginationV1.PagingRequest{Offset: &off, Limit: &lim})
	require.NoError(t, err)
	assert.Empty(t, items)

	// 删除
	require.NoError(t, repo.DeleteByID(ctx, "1"))
	require.NoError(t, c.DeleteCollection(ctx, name))
}

func strPtr(s string) *string { return &s }
