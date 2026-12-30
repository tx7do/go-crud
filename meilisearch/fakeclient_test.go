package meilisearch

// fake client 离线测试：ServiceManager / IndexManager 均为 SDK 接口，
// 伪造实现只覆写用到的方法（未覆盖方法一旦被调用即 panic，测试仅触达覆盖面）。
// 网络相关的集成链路另见 client_test.go 的 KRATOS_IT 门禁测试。

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	meilisearch "github.com/meilisearch/meilisearch-go"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"

	"github.com/tx7do/go-crud/meilisearch/mixin"
	"github.com/tx7do/go-crud/viewer"
)

// ---------- 测试实体 ----------

// tEntity 嵌入 TenantID mixin 的 tenant-scoped 实体。
type tEntity struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
	mixin.TenantID
}

// tPlainEntity 非 tenant-scoped 实体（无 mixin）。
type tPlainEntity struct {
	ID    int64  `json:"id"`
	Title string `json:"title"`
}

// ---------- 共享上下文 ----------

// testEnforceViewer 最小 viewer.Context 实现（与其它模块一致）。
type testEnforceViewer struct {
	tid      int64
	platform bool
	system   bool
}

func (v testEnforceViewer) UserID() int64                  { return 0 }
func (v testEnforceViewer) TenantID() int64                { return v.tid }
func (v testEnforceViewer) OrgUnitID() int64               { return 0 }
func (v testEnforceViewer) Permissions() []string          { return nil }
func (v testEnforceViewer) Roles() []string                { return nil }
func (v testEnforceViewer) DataScope() []viewer.DataScope  { return nil }
func (v testEnforceViewer) TraceID() string                { return "" }
func (v testEnforceViewer) HasPermission(_, _ string) bool { return false }
func (v testEnforceViewer) IsPlatformContext() bool        { return v.platform }
func (v testEnforceViewer) IsTenantContext() bool          { return v.tid > 0 && !v.platform && !v.system }
func (v testEnforceViewer) IsSystemContext() bool          { return v.system }
func (v testEnforceViewer) ShouldAudit() bool              { return true }

// fcCtx7 租户 7 业务视图；fcCtxPlatform 平台视图。
var (
	fcCtx7        = viewer.WithContext(context.Background(), testEnforceViewer{tid: 7})
	fcCtxPlatform = viewer.WithContext(context.Background(), testEnforceViewer{platform: true})
)

// ---------- fake 实现 ----------

// fakeTaskInfo 构造已受理任务信息。
func fakeTaskInfo(uid int64) *meilisearch.TaskInfo {
	return &meilisearch.TaskInfo{
		Status:   meilisearch.TaskStatusEnqueued,
		TaskUID:  uid,
		IndexUID: "idx",
	}
}

// fakeTask 构造任务终态。
func fakeTask(uid int64, status meilisearch.TaskStatus, deleted int64) *meilisearch.Task {
	return &meilisearch.Task{
		Status:   status,
		TaskUID:  uid,
		IndexUID: "idx",
		Details:  meilisearch.Details{DeletedDocuments: deleted, IndexedDocuments: deleted},
	}
}

// fakeFailedTask 构造带 API 错误码的失败任务终态。
func fakeFailedTask(uid int64, code meilisearch.APIErrCode) *meilisearch.Task {
	return &meilisearch.Task{
		Status:   meilisearch.TaskStatusFailed,
		TaskUID:  uid,
		IndexUID: "idx",
		Error:    meilisearch.APIErrorDetails{Code: code, Message: "fake " + string(code)},
	}
}

// fakeIndexManager 索引操作替身：内存文档集 + 捕获面 + 回放面。
type fakeIndexManager struct {
	meilisearch.IndexManager

	// 捕获面
	searchRequests      []*meilisearch.SearchRequest
	browseRequests      []*meilisearch.DocumentsQuery
	addedDocs           [][]map[string]any
	updatedDocs         [][]map[string]any
	deletedIDs          [][]string
	deletedFilter       string
	getDocumentIDs      []string
	capturedOptions     []*meilisearch.DocumentOptions
	filterableAttrs     *[]any
	sortableAttrs       *[]string
	searchableAttrs     *[]string
	displayedAttrs      *[]string
	paginationSetting   *meilisearch.Pagination
	getDocumentsPagenum int

	// 回放面
	docs       []map[string]any // 内存文档集（GetDocuments/Search 回放）
	searchResp *meilisearch.SearchResponse
	searchErr  error
	browseErr  error
	addErr     error
	updateErr  error
	deleteErr  error
	getDocErr  error
	waitTask   *meilisearch.Task
	waitErr    error
	total      int64 // 浏览回放的 Total；0 时回退 len(docs)
	pkSetting  string
}

func (f *fakeIndexManager) Search(_ context.Context, query string, req *meilisearch.SearchRequest) (*meilisearch.SearchResponse, error) {
	if req != nil {
		rq := *req
		rq.Query = query
		f.searchRequests = append(f.searchRequests, &rq)
	}
	if f.searchErr != nil {
		return nil, f.searchErr
	}
	if f.searchResp != nil {
		return f.searchResp, nil
	}
	return &meilisearch.SearchResponse{
		Hits:               hitsFromDocs(f.docs),
		EstimatedTotalHits: int64(len(f.docs)),
		TotalHits:          int64(len(f.docs)),
		Query:              query,
	}, nil
}

func (f *fakeIndexManager) GetDocuments(_ context.Context, param *meilisearch.DocumentsQuery, resp *meilisearch.DocumentsResult) error {
	if param != nil {
		f.browseRequests = append(f.browseRequests, param)
	}
	if f.browseErr != nil {
		return f.browseErr
	}
	docs := filterDocsByIds(f.docs, param)
	results := make(meilisearch.Hits, 0, len(docs))
	results = append(results, hitsFromDocs(docs)...)
	resp.Results = results
	if f.total > 0 {
		resp.Total = f.total
	} else {
		resp.Total = int64(len(docs))
	}
	if param != nil {
		resp.Limit = param.Limit
		resp.Offset = param.Offset
	}
	return nil
}

func (f *fakeIndexManager) GetDocument(_ context.Context, identifier string, _ *meilisearch.DocumentQuery, out any) error {
	f.getDocumentIDs = append(f.getDocumentIDs, identifier)
	if f.getDocErr != nil {
		return f.getDocErr
	}
	for _, doc := range f.docs {
		if docIdentifier(doc) == identifier {
			raw, err := json.Marshal(doc)
			if err != nil {
				return err
			}
			return json.Unmarshal(raw, out)
		}
	}
	// 复刻服务端 document_not_found
	return &meilisearch.Error{
		APIError:   meilisearch.APIErrorDetails{Code: meilisearch.APIErrCodeDocumentNotFound},
		StatusCode: 404,
	}
}

func (f *fakeIndexManager) AddDocuments(_ context.Context, documentsPtr any, opts *meilisearch.DocumentOptions) (*meilisearch.TaskInfo, error) {
	docs, err := docsFromAny(documentsPtr)
	if err != nil {
		return nil, err
	}
	f.addedDocs = append(f.addedDocs, docs)
	f.capturedOptions = append(f.capturedOptions, opts)
	if f.addErr != nil {
		return nil, f.addErr
	}
	f.docs = append(f.docs, docs...)
	return fakeTaskInfo(101), nil
}

func (f *fakeIndexManager) UpdateDocuments(_ context.Context, documentsPtr any, opts *meilisearch.DocumentOptions) (*meilisearch.TaskInfo, error) {
	docs, err := docsFromAny(documentsPtr)
	if err != nil {
		return nil, err
	}
	f.updatedDocs = append(f.updatedDocs, docs)
	f.capturedOptions = append(f.capturedOptions, opts)
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	for _, upd := range docs {
		id := docIdentifier(upd)
		replaced := false
		for i, doc := range f.docs {
			if docIdentifier(doc) == id {
				merged := make(map[string]any, len(doc)+len(upd))
				for k, v := range doc {
					merged[k] = v
				}
				for k, v := range upd {
					merged[k] = v
				}
				f.docs[i] = merged
				replaced = true
				break
			}
		}
		if !replaced {
			f.docs = append(f.docs, upd)
		}
	}
	return fakeTaskInfo(102), nil
}

func (f *fakeIndexManager) DeleteDocument(_ context.Context, identifier string, _ *meilisearch.DocumentOptions) (*meilisearch.TaskInfo, error) {
	f.deletedIDs = append(f.deletedIDs, []string{identifier})
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	f.docs = removeDocsByIds(f.docs, []string{identifier})
	return fakeTaskInfo(103), nil
}

func (f *fakeIndexManager) DeleteDocuments(_ context.Context, identifiers []string, _ *meilisearch.DocumentOptions) (*meilisearch.TaskInfo, error) {
	f.deletedIDs = append(f.deletedIDs, identifiers)
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	f.docs = removeDocsByIds(f.docs, identifiers)
	return fakeTaskInfo(104), nil
}

func (f *fakeIndexManager) DeleteDocumentsByFilter(_ context.Context, filter any, _ *meilisearch.DocumentOptions) (*meilisearch.TaskInfo, error) {
	if s, ok := filter.(string); ok {
		f.deletedFilter = s
	}
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	f.docs = nil
	return fakeTaskInfo(105), nil
}

func (f *fakeIndexManager) UpdateFilterableAttributes(_ context.Context, request *[]any) (*meilisearch.TaskInfo, error) {
	f.filterableAttrs = request
	return fakeTaskInfo(106), nil
}

func (f *fakeIndexManager) UpdateSortableAttributes(_ context.Context, request *[]string) (*meilisearch.TaskInfo, error) {
	f.sortableAttrs = request
	return fakeTaskInfo(107), nil
}

func (f *fakeIndexManager) UpdateSearchableAttributes(_ context.Context, request *[]string) (*meilisearch.TaskInfo, error) {
	f.searchableAttrs = request
	return fakeTaskInfo(108), nil
}

func (f *fakeIndexManager) UpdateDisplayedAttributes(_ context.Context, request *[]string) (*meilisearch.TaskInfo, error) {
	f.displayedAttrs = request
	return fakeTaskInfo(109), nil
}

func (f *fakeIndexManager) UpdatePagination(_ context.Context, request *meilisearch.Pagination) (*meilisearch.TaskInfo, error) {
	f.paginationSetting = request
	return fakeTaskInfo(110), nil
}

func (f *fakeIndexManager) GetSettings(context.Context) (*meilisearch.Settings, error) {
	return &meilisearch.Settings{
		FilterableAttributes: []string{"tenant_id"},
		SortableAttributes:   []string{"id"},
	}, nil
}

func (f *fakeIndexManager) FetchPrimaryKey(context.Context) (*string, error) {
	pk := "id"
	if f.pkSetting != "" {
		pk = f.pkSetting
	}
	return &pk, nil
}

// fakeServiceManager 服务替身：绑定索引替身与任务回放。
type fakeServiceManager struct {
	meilisearch.ServiceManager

	index *fakeIndexManager

	waitTasks map[int64]*meilisearch.Task
	waitErr   error

	getIndexResult *meilisearch.IndexResult
	getIndexErr    error
	getIndexCalls  int

	healthErr    error
	healthStatus string
	versionErr   error

	createdIndexes []*meilisearch.IndexConfig
	deletedUIDs    []string
}

func (f *fakeServiceManager) Index(string) meilisearch.IndexManager {
	return f.index
}

func (f *fakeServiceManager) WaitForTask(_ context.Context, taskUID int64, _ time.Duration) (*meilisearch.Task, error) {
	if f.waitErr != nil {
		return nil, f.waitErr
	}
	if task, ok := f.waitTasks[taskUID]; ok {
		return task, nil
	}
	return fakeTask(taskUID, meilisearch.TaskStatusSucceeded, 0), nil
}

func (f *fakeServiceManager) GetIndex(_ context.Context, _ string) (*meilisearch.IndexResult, error) {
	f.getIndexCalls++
	if f.getIndexErr != nil {
		return nil, f.getIndexErr
	}
	if f.getIndexResult != nil {
		return f.getIndexResult, nil
	}
	return &meilisearch.IndexResult{UID: "idx", PrimaryKey: "id"}, nil
}

func (f *fakeServiceManager) CreateIndex(_ context.Context, config *meilisearch.IndexConfig) (*meilisearch.TaskInfo, error) {
	f.createdIndexes = append(f.createdIndexes, config)
	return fakeTaskInfo(201), nil
}

func (f *fakeServiceManager) DeleteIndex(_ context.Context, uid string) (*meilisearch.TaskInfo, error) {
	f.deletedUIDs = append(f.deletedUIDs, uid)
	return fakeTaskInfo(202), nil
}

func (f *fakeServiceManager) Health(context.Context) (*meilisearch.Health, error) {
	if f.healthErr != nil {
		return nil, f.healthErr
	}
	status := f.healthStatus
	if status == "" {
		status = "available"
	}
	return &meilisearch.Health{Status: status}, nil
}

func (f *fakeServiceManager) Version(context.Context) (*meilisearch.Version, error) {
	if f.versionErr != nil {
		return nil, f.versionErr
	}
	return &meilisearch.Version{PkgVersion: "1.0.0"}, nil
}

func (f *fakeServiceManager) Close() {}

// ---------- 组装助手 ----------

// newFakeRepo 构建绑定 fake 的仓库（索引名固定 idx）。
func newFakeRepo[ENTITY any](t *testing.T) (*fakeServiceManager, *fakeIndexManager, *Repository[ENTITY, ENTITY]) {
	t.Helper()
	svc := &fakeServiceManager{
		index:     &fakeIndexManager{},
		waitTasks: make(map[int64]*meilisearch.Task),
	}
	c, err := NewClient(WithServiceManager(svc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	repo := NewRepository[ENTITY, ENTITY](c, "idx", mapper.NewCopierMapper[ENTITY, ENTITY](), log.GetLogger())
	return svc, svc.index, repo
}

// newFakeClient 构建注入 fake ServiceManager 的客户端。
func newFakeClient(t *testing.T) *Client {
	t.Helper()
	_, _, c := newFakeClientWithSvc(t)
	return c
}

// newFakeClientWithSvc 构建客户端并返回其 fake 服务与索引替身（供捕获面断言）。
func newFakeClientWithSvc(t *testing.T) (*fakeServiceManager, *fakeIndexManager, *Client) {
	t.Helper()
	svc := &fakeServiceManager{
		index:     &fakeIndexManager{},
		waitTasks: make(map[int64]*meilisearch.Task),
	}
	c, err := NewClient(WithServiceManager(svc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return svc, svc.index, c
}

// ---------- 文档 <-> Hit 工具 ----------

// hitsFromDocs 把内存文档集转为 SDK Hit（字段 JSON 原样编码）。
func hitsFromDocs(docs []map[string]any) meilisearch.Hits {
	hits := make(meilisearch.Hits, 0, len(docs))
	for _, doc := range docs {
		hit := make(meilisearch.Hit, len(doc))
		for k, v := range doc {
			raw, err := json.Marshal(v)
			if err != nil {
				continue
			}
			hit[k] = raw
		}
		hits = append(hits, hit)
	}
	return hits
}

// docsFromAny 把任意文档参数归一为 map 切片（struct / []struct / []map 均可）。
func docsFromAny(v any) ([]map[string]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var docs []map[string]any
	if err := json.Unmarshal(raw, &docs); err != nil {
		return nil, err
	}
	return docs, nil
}

// docIdentifier 读文档主键（数字/字符串/原始 JSON 统一为字符串）。
func docIdentifier(doc map[string]any) string {
	v, ok := doc["id"]
	if !ok {
		return ""
	}
	switch t := v.(type) {
	case string:
		return t
	case float64:
		return trimFloat(t)
	case json.RawMessage:
		return rawIdentifierString(t)
	case []byte:
		return rawIdentifierString(json.RawMessage(t))
	}
	return ""
}

// trimFloat JSON 数字解码后还原字符串。
func trimFloat(f float64) string {
	if f == float64(int64(f)) {
		return strconv.FormatInt(int64(f), 10)
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

// filterDocsByIds 模拟 browse 端点的 Ids 过滤（其余过滤仅捕获不仿真）。
func filterDocsByIds(docs []map[string]any, param *meilisearch.DocumentsQuery) []map[string]any {
	if param == nil || len(param.Ids) == 0 {
		return docs
	}
	wanted := make(map[string]bool, len(param.Ids))
	for _, id := range param.Ids {
		wanted[id] = true
	}
	out := make([]map[string]any, 0, len(docs))
	for _, doc := range docs {
		if wanted[docIdentifier(doc)] {
			out = append(out, doc)
		}
	}
	return out
}

// removeDocsByIds 从内存文档集中移除指定主键。
func removeDocsByIds(docs []map[string]any, ids []string) []map[string]any {
	remove := make(map[string]bool, len(ids))
	for _, id := range ids {
		remove[id] = true
	}
	out := make([]map[string]any, 0, len(docs))
	for _, doc := range docs {
		if !remove[docIdentifier(doc)] {
			out = append(out, doc)
		}
	}
	return out
}

// docsOf 把实体切片归一为内存文档集（测试夹具）。
func docsOf(t *testing.T, ents any) []map[string]any {
	t.Helper()
	docs, err := docsFromAny(ents)
	require.NoError(t, err)
	return docs
}
