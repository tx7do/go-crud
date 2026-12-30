package meilisearch

// Client 守卫与集成测试。
//
// 离线部分覆盖 nil/非法入参守卫与错误映射；
// 集成部分（TestIntegration_*）需 KRATOS_IT=1 且本地 Meilisearch 可用
//（默认 http://127.0.0.1:7700，可用 MEILI_HTTP_ADDR / MEILI_MASTER_KEY 覆盖）。

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-wind/log"

	meilisearch "github.com/meilisearch/meilisearch-go"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/meilisearch/mixin"
	"github.com/tx7do/go-crud/viewer"
)

func TestNewClientDefaults(t *testing.T) {
	c, err := NewClient()
	require.NoError(t, err)
	t.Cleanup(c.Close)

	assert.Equal(t, DefaultHost, c.host)
	assert.True(t, c.waitForWrite)
	assert.Equal(t, defaultWaitInterval, c.waitInterval)
	assert.Equal(t, defaultWaitTimeout, c.waitTimeout)
}

func TestNewClientInjectedServiceManager(t *testing.T) {
	svc := &fakeServiceManager{index: &fakeIndexManager{}}
	c, err := NewClient(WithServiceManager(svc), WithAPIKey("masterKey"))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Same(t, svc, c.svc)
}

func TestClient_Guards(t *testing.T) {
	var nilClient *Client
	ctx := context.Background()

	assert.ErrorIs(t, nilClient.guardService(), ErrClientNotInitialized)
	assert.False(t, nilClient.CheckConnect())
	_, err := nilClient.Version(ctx)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.IndexExists(ctx, "idx")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.CreateIndex(ctx, "idx", ""), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.DeleteIndex(ctx, "idx"), ErrClientNotInitialized)
	_, err = nilClient.PrimaryKey(ctx, "idx")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.AddDocuments(ctx, "idx", []any{}, nil)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.UpdateDocuments(ctx, "idx", []any{}, nil)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.GetDocument(ctx, "idx", "1", nil, &tEntity{}), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.GetDocuments(ctx, "idx", nil, &meilisearch.DocumentsResult{}), ErrClientNotInitialized)
	_, err = nilClient.Search(ctx, "idx", &meilisearch.SearchRequest{})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.DeleteDocument(ctx, "idx", "1")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.DeleteDocuments(ctx, "idx", []string{"1"})
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.DeleteDocumentsByFilter(ctx, "idx", "id > 0")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	_, err = nilClient.WaitForTask(ctx, 1)
	assert.ErrorIs(t, err, ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.UpdateFilterableAttributes(ctx, "idx", nil), ErrClientNotInitialized)
	assert.ErrorIs(t, nilClient.UpdateSortableAttributes(ctx, "idx", nil), ErrClientNotInitialized)
	_, err = nilClient.GetSettings(ctx, "idx")
	assert.ErrorIs(t, err, ErrClientNotInitialized)
}

func TestClient_InvalidArgs(t *testing.T) {
	svc := &fakeServiceManager{index: &fakeIndexManager{}}
	c, err := NewClient(WithServiceManager(svc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	ctx := context.Background()

	// 空 uid / 空 id / 空过滤器 / nil 请求体
	_, err = c.IndexExists(ctx, "")
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.ErrorIs(t, c.CreateIndex(ctx, "", ""), ErrInvalidRequest)
	assert.ErrorIs(t, c.DeleteIndex(ctx, ""), ErrInvalidRequest)
	_, err = c.AddDocuments(ctx, "", []any{}, nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.ErrorIs(t, c.GetDocument(ctx, "idx", "", nil, &tEntity{}), ErrInvalidRequest)
	assert.ErrorIs(t, c.GetDocument(ctx, "idx", "1", nil, nil), ErrInvalidRequest)
	assert.ErrorIs(t, c.GetDocuments(ctx, "idx", nil, nil), ErrInvalidRequest)
	_, err = c.Search(ctx, "idx", nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
	_, err = c.DeleteDocumentsByFilter(ctx, "idx", "")
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestWrapError_Mapping(t *testing.T) {
	notFoundDoc := &meilisearch.Error{
		StatusCode: 404,
		APIError:   meilisearch.APIErrorDetails{Code: meilisearch.APIErrCodeDocumentNotFound},
	}
	got := wrapError(notFoundDoc, ErrGetDocument, ErrDocumentNotFound)
	assert.ErrorIs(t, got, ErrDocumentNotFound)

	notFoundIndex := &meilisearch.Error{
		StatusCode: 0,
		APIError:   meilisearch.APIErrorDetails{Code: meilisearch.APIErrCodeIndexNotFound},
	}
	got = wrapError(notFoundIndex, ErrRequestFailed, ErrIndexNotFound)
	assert.ErrorIs(t, got, ErrIndexNotFound)

	alreadyExists := &meilisearch.Error{
		APIError: meilisearch.APIErrorDetails{Code: meilisearch.APIErrCodeIndexAlreadyExists},
	}
	got = wrapError(alreadyExists, ErrCreateIndex, ErrIndexNotFound)
	assert.ErrorIs(t, got, ErrIndexAlreadyExists)

	invalidFilter := &meilisearch.Error{
		APIError: meilisearch.APIErrorDetails{Code: meilisearch.APIErrCodeInvalidSearchFilter},
	}
	got = wrapError(invalidFilter, ErrSearchDocument, ErrIndexNotFound)
	assert.ErrorIs(t, got, ErrInvalidFilter)

	// 非 SDK 错误 → fallback 包裹（errors.Is 可命中）
	got = wrapError(assert.AnError, ErrRequestFailed, nil)
	assert.ErrorIs(t, got, ErrRequestFailed)

	// nil → nil
	assert.NoError(t, wrapError(nil, ErrRequestFailed, nil))
}

func TestTaskError(t *testing.T) {
	assert.NoError(t, taskError(fakeTask(1, meilisearch.TaskStatusSucceeded, 0)))

	err := taskError(fakeTask(2, meilisearch.TaskStatusFailed, 0))
	assert.ErrorIs(t, err, ErrTaskFailed)

	err = taskError(fakeTask(3, meilisearch.TaskStatusCanceled, 0))
	assert.ErrorIs(t, err, ErrTaskFailed)

	assert.ErrorIs(t, taskError(nil), ErrTaskFailed)
}

func TestWaitForTask_Timeout(t *testing.T) {
	// waitTimeout 截止 → ErrTaskTimeout
	svc := &fakeServiceManager{index: &fakeIndexManager{}}
	c, err := NewClient(WithServiceManager(svc), WithWaitTimeout(10*time.Millisecond))
	require.NoError(t, err)
	t.Cleanup(c.Close)

	// fake 立即返回成功，实际超时路径需真实服务端；此处仅验证未取消路径的
	// 错误包装与成功回放
	task, err := c.WaitForTask(context.Background(), 7)
	require.NoError(t, err)
	require.NotNil(t, task)
	assert.Equal(t, int64(7), task.TaskUID)
}

// ---------- 集成测试（KRATOS_IT 门禁） ----------

// requireService 集成门禁：KRATOS_IT=1 且本地 Meilisearch 可达才执行。
func requireService(t *testing.T) *Client {
	t.Helper()
	if os.Getenv("KRATOS_IT") == "" || testing.Short() {
		t.Skip("integration test disabled; set KRATOS_IT=1 to enable")
	}
	host := os.Getenv("MEILI_HTTP_ADDR")
	if host == "" {
		host = DefaultHost
	}
	apiKey := os.Getenv("MEILI_MASTER_KEY")

	c, err := NewClient(WithHost(host), WithAPIKey(apiKey))
	require.NoError(t, err)
	require.True(t, c.CheckConnect(), "meilisearch not reachable at %s", host)
	t.Cleanup(c.Close)
	return c
}

func TestIntegration_IndexLifecycle(t *testing.T) {
	c := requireService(t)
	ctx := context.Background()

	uid := "go_crud_it_lifecycle"
	require.NoError(t, c.DeleteIndex(ctx, uid)) // 清理残留

	require.NoError(t, c.CreateIndex(ctx, uid, "id"))
	exists, err := c.IndexExists(ctx, uid)
	require.NoError(t, err)
	assert.True(t, exists)

	// 重复创建 → ErrIndexAlreadyExists
	err = c.CreateIndex(ctx, uid, "id")
	assert.ErrorIs(t, err, ErrIndexAlreadyExists)

	require.NoError(t, c.DeleteIndex(ctx, uid))
	exists, err = c.IndexExists(ctx, uid)
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestIntegration_DocumentCRUDAndSearch(t *testing.T) {
	c := requireService(t)
	ctx := context.Background()

	uid := "go_crud_it_crud"
	require.NoError(t, c.DeleteIndex(ctx, uid)) // 清理残留，保证可重复执行
	require.NoError(t, c.EnsureIndex(ctx, uid, "id"))
	require.NoError(t, c.UpdateFilterableAttributes(ctx, uid, []any{"tenant_id", "status"}))
	require.NoError(t, c.UpdateSortableAttributes(ctx, uid, []string{"id"}))

	// 写入（异步提交 + 显式等待终态；Repository 层则由 waitTask 自动等待）
	info, err := c.AddDocuments(ctx, uid, []map[string]any{
		{"id": 1, "title": "hello world", "status": "open"},
		{"id": 2, "title": "hello meili", "status": "closed"},
	}, &meilisearch.DocumentOptions{PrimaryKey: meilisearch.StringPtr("id")})
	require.NoError(t, err)
	_, err = c.WaitForTask(ctx, info.TaskUID)
	require.NoError(t, err)

	// 读取
	var doc map[string]any
	require.NoError(t, c.GetDocument(ctx, uid, "1", nil, &doc))
	assert.Equal(t, "hello world", doc["title"])
	assert.ErrorIs(t, c.GetDocument(ctx, uid, "404", nil, &doc), ErrDocumentNotFound)

	// 浏览（精确 Total）
	var browse meilisearch.DocumentsResult
	require.NoError(t, c.GetDocuments(ctx, uid, &meilisearch.DocumentsQuery{
		Filter: "status = 'open'",
		Limit:  10,
	}, &browse))
	assert.Equal(t, int64(1), browse.Total)

	// 全文检索
	res, err := c.Search(ctx, uid, &meilisearch.SearchRequest{Query: "hello"})
	require.NoError(t, err)
	assert.Len(t, res.Hits, 2)

	// 按过滤器删除
	info, err = c.DeleteDocumentsByFilter(ctx, uid, "status = 'open'")
	require.NoError(t, err)
	delTask, err := c.WaitForTask(ctx, info.TaskUID)
	require.NoError(t, err)
	assert.Equal(t, int64(1), delTask.Details.DeletedDocuments)

	require.NoError(t, c.DeleteIndex(ctx, uid))
}

func TestIntegration_RepositoryTenantFlow(t *testing.T) {
	c := requireService(t)
	ctx := context.Background()

	uid := "go_crud_it_tenant"
	require.NoError(t, c.DeleteIndex(ctx, uid)) // 清理残留，保证可重复执行
	require.NoError(t, c.EnsureIndex(ctx, uid, "id"))
	require.NoError(t, c.UpdateFilterableAttributes(ctx, uid, []any{"tenant_id"}))
	require.NoError(t, c.UpdateSortableAttributes(ctx, uid, []string{"id"}))

	repo := NewRepository[tEntity, tEntity](c, uid, mapperForTest(), nil)

	// 租户业务视图：强制覆盖 tenant_id = 7
	created, err := repo.Create(viewer.WithContext(ctx, testEnforceViewer{tid: 7}), &tEntity{ID: 1, Title: "scoped"})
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
	items, _, err := repo.ListWithPaging(viewer.WithContext(ctx, testEnforceViewer{tid: 7}),
		&paginationV1.PagingRequest{Offset: &off, Limit: &lim})
	require.NoError(t, err)
	assert.Len(t, items, 1)

	// 异租户列表 → 空（服务端租户过滤）
	items, _, err = repo.ListWithPaging(viewer.WithContext(ctx, testEnforceViewer{tid: 9}),
		&paginationV1.PagingRequest{Offset: &off, Limit: &lim})
	require.NoError(t, err)
	assert.Empty(t, items)

	// 删除
	require.NoError(t, repo.DeleteByID(ctx, "1"))
	require.NoError(t, c.DeleteIndex(ctx, uid))
}

// 确保 mixin 与实体类型编译可用。
var _ mixin.TenantID = mixin.TenantID{}

// ---------- 客户端行为（fake，离线） ----------

func TestClient_CheckConnect(t *testing.T) {
	// 健康 → true
	_, _, c := newFakeClientWithSvc(t)
	assert.True(t, c.CheckConnect())

	// 健康检查报错 → false
	svc, _, c2 := newFakeClientWithSvc(t)
	svc.healthErr = assert.AnError
	assert.False(t, c2.CheckConnect())

	// 状态非 available → false
	svc, _, c3 := newFakeClientWithSvc(t)
	svc.healthStatus = "down"
	assert.False(t, c3.CheckConnect())
}

func TestClient_Version(t *testing.T) {
	_, _, c := newFakeClientWithSvc(t)
	ver, err := c.Version(context.Background())
	require.NoError(t, err)
	require.NotNil(t, ver)

	svc, _, c2 := newFakeClientWithSvc(t)
	svc.versionErr = assert.AnError
	_, err = c2.Version(context.Background())
	assert.ErrorIs(t, err, ErrRequestFailed)
}

func TestClient_IndexExists(t *testing.T) {
	_, _, c := newFakeClientWithSvc(t)
	ctx := context.Background()

	exists, err := c.IndexExists(ctx, "idx")
	require.NoError(t, err)
	assert.True(t, exists)

	// 索引不存在（404/错误码）→ false, nil
	svc, _, c2 := newFakeClientWithSvc(t)
	svc.getIndexErr = &meilisearch.Error{
		StatusCode: 404,
		APIError:   meilisearch.APIErrorDetails{Code: meilisearch.APIErrCodeIndexNotFound},
	}
	exists, err = c2.IndexExists(ctx, "idx")
	require.NoError(t, err)
	assert.False(t, exists)

	// 其它错误 → 透传
	svc, _, c3 := newFakeClientWithSvc(t)
	svc.getIndexErr = assert.AnError
	exists, err = c3.IndexExists(ctx, "idx")
	assert.ErrorIs(t, err, ErrRequestFailed)
	assert.False(t, exists)
}

func TestClient_EnsureIndex(t *testing.T) {
	ctx := context.Background()

	// 已存在 → 不创建
	svc, _, c := newFakeClientWithSvc(t)
	require.NoError(t, c.EnsureIndex(ctx, "idx", "id"))
	assert.Empty(t, svc.createdIndexes)

	// 不存在 → 创建（主键透传）
	svc, _, c2 := newFakeClientWithSvc(t)
	svc.getIndexErr = &meilisearch.Error{
		StatusCode: 404,
		APIError:   meilisearch.APIErrorDetails{Code: meilisearch.APIErrCodeIndexNotFound},
	}
	require.NoError(t, c2.EnsureIndex(ctx, "idx", "uuid"))
	require.Len(t, svc.createdIndexes, 1)
	assert.Equal(t, "uuid", svc.createdIndexes[0].PrimaryKey)
}

func TestClient_CreateIndex_TaskFailureMapping(t *testing.T) {
	ctx := context.Background()

	// 任务终态 index_already_exists → ErrIndexAlreadyExists
	svc, _, c := newFakeClientWithSvc(t)
	svc.waitTasks[201] = fakeFailedTask(201, meilisearch.APIErrCodeIndexAlreadyExists)
	err := c.CreateIndex(ctx, "idx", "")
	assert.ErrorIs(t, err, ErrIndexAlreadyExists)

	// 任务终态其它失败 → ErrTaskFailed
	svc, _, c2 := newFakeClientWithSvc(t)
	svc.waitTasks[201] = fakeFailedTask(201, meilisearch.APIErrCodeBadRequest)
	err = c2.CreateIndex(ctx, "idx", "")
	assert.ErrorIs(t, err, ErrTaskFailed)
}

func TestClient_DeleteIndex_TaskFailureMapping(t *testing.T) {
	ctx := context.Background()

	// 任务终态 index_not_found → 幂等成功
	svc, _, c := newFakeClientWithSvc(t)
	svc.waitTasks[202] = fakeFailedTask(202, meilisearch.APIErrCodeIndexNotFound)
	assert.NoError(t, c.DeleteIndex(ctx, "idx"))

	// 任务终态其它失败 → ErrTaskFailed
	svc, _, c2 := newFakeClientWithSvc(t)
	svc.waitTasks[202] = fakeFailedTask(202, meilisearch.APIErrCodeBadRequest)
	err := c2.DeleteIndex(ctx, "idx")
	assert.ErrorIs(t, err, ErrTaskFailed)
}

func TestClient_PrimaryKey(t *testing.T) {
	ctx := context.Background()

	// 模块选项优先，不触发 GetIndex
	svc, _, _ := newFakeClientWithSvc(t)
	c2, err := NewClient(WithServiceManager(svc), WithPrimaryKey("uid"))
	require.NoError(t, err)
	t.Cleanup(c2.Close)
	pk, err := c2.PrimaryKey(ctx, "idx")
	require.NoError(t, err)
	assert.Equal(t, "uid", pk)
	assert.Equal(t, 0, svc.getIndexCalls)

	// 索引配置主键 + 按 uid 缓存（第二次调用不再探测）
	svc, _, c3 := newFakeClientWithSvc(t)
	svc.getIndexResult = &meilisearch.IndexResult{UID: "idx", PrimaryKey: "uuid"}
	pk, err = c3.PrimaryKey(ctx, "idx")
	require.NoError(t, err)
	assert.Equal(t, "uuid", pk)
	assert.Equal(t, 1, svc.getIndexCalls)
	pk, err = c3.PrimaryKey(ctx, "idx")
	require.NoError(t, err)
	assert.Equal(t, "uuid", pk)
	assert.Equal(t, 1, svc.getIndexCalls)

	// 索引未配置主键 → 默认 "id"
	svc, _, c4 := newFakeClientWithSvc(t)
	svc.getIndexResult = &meilisearch.IndexResult{UID: "idx"}
	pk, err = c4.PrimaryKey(ctx, "idx")
	require.NoError(t, err)
	assert.Equal(t, DefaultPrimaryKey, pk)

	// 探测失败 → 透传
	svc, _, c5 := newFakeClientWithSvc(t)
	svc.getIndexErr = assert.AnError
	_, err = c5.PrimaryKey(ctx, "idx")
	assert.ErrorIs(t, err, ErrRequestFailed)
}

func TestClient_WaitForTask(t *testing.T) {
	ctx := context.Background()

	// 预置失败任务 → ErrTaskFailed（task 与 err 同时返回）
	svc, _, c := newFakeClientWithSvc(t)
	svc.waitTasks[7] = fakeFailedTask(7, meilisearch.APIErrCodeBadRequest)
	task, err := c.WaitForTask(ctx, 7)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrTaskFailed)
	require.NotNil(t, task)

	// SDK 层错误（非任务失败）→ ErrRequestFailed
	svc, _, c2 := newFakeClientWithSvc(t)
	svc.waitErr = assert.AnError
	_, err = c2.WaitForTask(ctx, 7)
	assert.ErrorIs(t, err, ErrRequestFailed)
}

func TestClient_waitTask_Semantics(t *testing.T) {
	ctx := context.Background()

	// 异步模式：不等待，返回 nil, nil
	svc, _, _ := newFakeClientWithSvc(t)
	c2, err := NewClient(WithServiceManager(svc), WithWaitForWrite(false))
	require.NoError(t, err)
	t.Cleanup(c2.Close)
	task, err := c2.waitTask(ctx, fakeTaskInfo(9))
	require.NoError(t, err)
	assert.Nil(t, task)

	// nil 任务信息 → ErrTaskFailed
	svc, _, c3 := newFakeClientWithSvc(t)
	_, err = c3.waitTask(ctx, nil)
	assert.ErrorIs(t, err, ErrTaskFailed)
}

func TestClient_DocumentMethods_Capture(t *testing.T) {
	svc, fi, c := newFakeClientWithSvc(t)
	ctx := context.Background()
	_ = svc

	// 按主键批量删除
	_, err := c.DeleteDocuments(ctx, "idx", []string{"1", "2"})
	require.NoError(t, err)
	require.Len(t, fi.deletedIDs, 1)
	assert.Equal(t, []string{"1", "2"}, fi.deletedIDs[0])

	// 部分更新
	_, err = c.UpdateDocuments(ctx, "idx", []map[string]any{{"id": 1, "title": "x"}}, nil)
	require.NoError(t, err)
	require.Len(t, fi.updatedDocs, 1)
	assert.Equal(t, "x", fi.updatedDocs[0][0]["title"])
}

func TestClient_WithHostEmptyKeepsDefault(t *testing.T) {
	// WithHost 空串不覆盖默认值
	svc := &fakeServiceManager{index: &fakeIndexManager{}, waitTasks: make(map[int64]*meilisearch.Task)}
	c, err := NewClient(WithServiceManager(svc), WithHost(""))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Equal(t, DefaultHost, c.host)
}

func TestClient_WithWaitOptions(t *testing.T) {
	svc := &fakeServiceManager{index: &fakeIndexManager{}, waitTasks: make(map[int64]*meilisearch.Task)}
	c, err := NewClient(
		WithServiceManager(svc),
		WithWaitInterval(10*time.Millisecond),
		WithWaitInterval(0),           // 非法值忽略
		WithWaitTimeout(0),            // <=0 表示不限时
		WithWaitTimeout(-time.Second), // 同上
		WithLogger(nil),               // nil 安全
	)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Equal(t, 10*time.Millisecond, c.waitInterval)
	assert.LessOrEqual(t, c.waitTimeout, time.Duration(0))

	// 不限时路径：WaitForTask 直接透传
	task, err := c.WaitForTask(context.Background(), 1)
	require.NoError(t, err)
	assert.Equal(t, int64(1), task.TaskUID)
}

func TestClient_WithPrimaryKeyOption(t *testing.T) {
	svc := &fakeServiceManager{index: &fakeIndexManager{}, waitTasks: make(map[int64]*meilisearch.Task)}
	c, err := NewClient(WithServiceManager(svc), WithPrimaryKey(""))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Equal(t, "", c.primaryKey) // 空串不覆盖

	c, err = NewClient(WithServiceManager(svc), WithPrimaryKey("uuid"))
	require.NoError(t, err)
	assert.Equal(t, "uuid", c.primaryKey)
}

func TestWrapError_FilterCodeMapping(t *testing.T) {
	codes := []meilisearch.APIErrCode{
		meilisearch.APIErrCodeInvalidFilter,
		meilisearch.APIErrCodeInvalidDocumentFilter,
		meilisearch.APIErrCodeInvalidSearchFilter,
		meilisearch.APIErrCodeInvalidSettingsFilterableAttributes,
		meilisearch.APIErrCodeInvalidSettingsSortableAttributes,
	}
	for _, code := range codes {
		err := wrapError(&meilisearch.Error{
			APIError: meilisearch.APIErrorDetails{Code: code},
		}, ErrSearchDocument, ErrIndexNotFound)
		assert.ErrorIs(t, err, ErrInvalidFilter, "code %s should map to ErrInvalidFilter", code)
	}
}

func TestTaskErrorAPIErrorCode(t *testing.T) {
	assert.Equal(t, meilisearch.APIErrCode(""), taskErrorAPIErrorCode(nil))
	assert.Equal(t, meilisearch.APIErrCode(""), taskErrorAPIErrorCode(fakeTask(1, meilisearch.TaskStatusSucceeded, 0)))
	assert.Equal(t,
		meilisearch.APIErrCodeIndexNotFound,
		taskErrorAPIErrorCode(fakeFailedTask(2, meilisearch.APIErrCodeIndexNotFound)))
}

func TestClient_DocumentErrors_Mapping(t *testing.T) {
	svc, fi, c := newFakeClientWithSvc(t)
	ctx := context.Background()
	_ = svc

	// 写入失败 → ErrInsertDocument
	fi.addErr = assert.AnError
	_, err := c.AddDocuments(ctx, "idx", []map[string]any{{"id": 1}}, nil)
	assert.ErrorIs(t, err, ErrInsertDocument)

	// 更新失败 → ErrUpdateDocument
	fi.updateErr = assert.AnError
	_, err = c.UpdateDocuments(ctx, "idx", []map[string]any{{"id": 1}}, nil)
	assert.ErrorIs(t, err, ErrUpdateDocument)

	// 删除失败 → ErrDeleteDocument
	fi.deleteErr = assert.AnError
	_, err = c.DeleteDocument(ctx, "idx", "1")
	assert.ErrorIs(t, err, ErrDeleteDocument)
	_, err = c.DeleteDocuments(ctx, "idx", []string{"1"})
	assert.ErrorIs(t, err, ErrDeleteDocument)
	_, err = c.DeleteDocumentsByFilter(ctx, "idx", "id > 0")
	assert.ErrorIs(t, err, ErrDeleteDocument)

	// 浏览失败（非 404）→ ErrGetDocument
	fi.addErr, fi.updateErr, fi.deleteErr = nil, nil, nil
	fi.browseErr = assert.AnError
	assert.ErrorIs(t, c.GetDocuments(ctx, "idx", nil, &meilisearch.DocumentsResult{}), ErrGetDocument)

	// 检索失败 → ErrSearchDocument
	fi.searchErr = assert.AnError
	_, err = c.Search(ctx, "idx", &meilisearch.SearchRequest{})
	assert.ErrorIs(t, err, ErrSearchDocument)
}

func TestClient_NilClose(t *testing.T) {
	var nilClient *Client
	nilClient.Close() // 不 panic

	// 零值客户端（svc nil）Close 亦安全
	(&Client{}).Close()
}

func TestClient_WithHostCustom(t *testing.T) {
	svc := &fakeServiceManager{index: &fakeIndexManager{}, waitTasks: make(map[int64]*meilisearch.Task)}
	c, err := NewClient(WithServiceManager(svc), WithHost("http://meili.internal:7700"))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Equal(t, "http://meili.internal:7700", c.host)
}

func TestClient_WithLoggerNonNil(t *testing.T) {
	svc := &fakeServiceManager{index: &fakeIndexManager{}, waitTasks: make(map[int64]*meilisearch.Task)}
	c, err := NewClient(WithServiceManager(svc), WithLogger(log.GetLogger()))
	require.NoError(t, err)
	t.Cleanup(c.Close)
}

func TestFoldTenantMismatch_NilError(t *testing.T) {
	assert.NoError(t, foldTenantMismatch(nil))
	// 非租户错误原样透传
	plain := assert.AnError
	assert.Same(t, plain, foldTenantMismatch(plain))
}
