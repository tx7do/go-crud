package typesense

// fake client 离线测试：SDK 高层封装全部经由 APIClientInterface（生成接口）发请求，
// 伪造实现只覆写用到的方法（未覆盖方法一旦被调用即 panic，测试仅触达覆盖面）。
// 网络相关的集成链路另见 client_test.go 的 KRATOS_IT 门禁测试。

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	sdk "github.com/typesense/typesense-go/v4/typesense"
	api "github.com/typesense/typesense-go/v4/typesense/api"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"

	"github.com/tx7do/go-crud/typesense/mixin"
	"github.com/tx7do/go-crud/viewer"
)

// ---------- 测试实体 ----------

// tEntity 嵌入 TenantID mixin 的 tenant-scoped 实体。
type tEntity struct {
	ID     int64  `json:"id"`
	Title  string `json:"title"`
	Status string `json:"status,omitempty"`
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

// tcCtx7 租户 7 业务视图；tcCtxPlatform 平台视图。
var (
	tcCtx7        = viewer.WithContext(context.Background(), testEnforceViewer{tid: 7})
	tcCtxPlatform = viewer.WithContext(context.Background(), testEnforceViewer{platform: true})
)

// ---------- fake 实现 ----------

// fakeAPIClient 记录调用参数并按预设回放结果的低层 API 替身。
// 覆盖面：集合生命周期 + 文档 CRUD + 检索 + JSONL 导入 + 健康。
type fakeAPIClient struct {
	sdk.APIClientInterface

	// 捕获面
	searchParams   []*api.SearchCollectionParams
	upsertedDocs   [][]map[string]any
	createdDocs    [][]map[string]any
	importedDocs   [][]map[string]any
	updatedPatches []map[string]any
	deletedFilters []string
	updatedFilters []string
	getDocumentIDs []string
	deletedDocIDs  []string
	createdSchema  []*api.CollectionSchema
	getCollection  []string
	deletedColls   []string

	// 回放面
	docs         []map[string]any // 内存文档集（检索/单文档读取回放）
	searchResult *api.SearchResult
	searchErr    error
	getDocErr    error
	upsertErr    error
	createErr    error
	updateErr    error
	deleteErr    error
	importErr    error
	getCollErr   error

	importSuccess bool // 逐条导入回放的成功标志
	collExists    bool
}

// ---------- 响应构造助手 ----------

func httpResp(status int) *http.Response {
	return &http.Response{StatusCode: status}
}

func docsToHits(docs []map[string]any) *[]api.SearchResultHit {
	hits := make([]api.SearchResultHit, 0, len(docs))
	for i := range docs {
		doc := docs[i]
		hits = append(hits, api.SearchResultHit{Document: &doc})
	}
	return &hits
}

func searchResultOf(docs []map[string]any) *api.SearchResult {
	found := len(docs)
	return &api.SearchResult{
		Found: &found,
		Hits:  docsToHits(docs),
	}
}

// ---------- 检索 ----------

func (f *fakeAPIClient) SearchCollectionWithResponse(_ context.Context, _ string, params *api.SearchCollectionParams, _ ...api.RequestEditorFn) (*api.SearchCollectionResponse, error) {
	if params != nil {
		f.searchParams = append(f.searchParams, params)
	}
	if f.searchErr != nil {
		return nil, f.searchErr
	}
	if f.searchResult != nil {
		return &api.SearchCollectionResponse{HTTPResponse: httpResp(200), JSON200: f.searchResult}, nil
	}
	return &api.SearchCollectionResponse{HTTPResponse: httpResp(200), JSON200: searchResultOf(f.docs)}, nil
}

// ---------- 文档写入 ----------

func (f *fakeAPIClient) IndexDocumentWithResponse(_ context.Context, _ string, params *api.IndexDocumentParams, body any, _ ...api.RequestEditorFn) (*api.IndexDocumentResponse, error) {
	doc, err := docFromAny(body)
	if err != nil {
		return nil, err
	}
	if params != nil && params.Action != nil && *params.Action == api.IndexActionUpsert {
		f.upsertedDocs = append(f.upsertedDocs, []map[string]any{doc})
	} else {
		f.createdDocs = append(f.createdDocs, []map[string]any{doc})
	}
	if f.upsertErr != nil {
		return &api.IndexDocumentResponse{HTTPResponse: httpResp(409)}, f.upsertErr
	}
	if f.createErr != nil && params != nil && params.Action == nil {
		return &api.IndexDocumentResponse{HTTPResponse: httpResp(409)}, f.createErr
	}
	f.docs = append(f.docs, doc)
	return &api.IndexDocumentResponse{HTTPResponse: httpResp(201), JSON201: &doc}, nil
}

func (f *fakeAPIClient) UpdateDocumentsWithResponse(_ context.Context, _ string, params *api.UpdateDocumentsParams, body any, _ ...api.RequestEditorFn) (*api.UpdateDocumentsResponse, error) {
	patch, err := docFromAny(body)
	if err != nil {
		return nil, err
	}
	if params != nil {
		f.updatedFilters = append(f.updatedFilters, deref(params.FilterBy))
	}
	f.updatedPatches = append(f.updatedPatches, patch)
	if f.updateErr != nil {
		return &api.UpdateDocumentsResponse{HTTPResponse: httpResp(404), JSON404: &api.ApiResponse{}}, f.updateErr
	}
	return &api.UpdateDocumentsResponse{
		HTTPResponse: httpResp(200),
		JSON200: &struct {
			NumUpdated int `json:"num_updated"`
		}{NumUpdated: len(f.docs)},
	}, nil
}

func (f *fakeAPIClient) DeleteDocumentsWithResponse(_ context.Context, _ string, params *api.DeleteDocumentsParams, _ ...api.RequestEditorFn) (*api.DeleteDocumentsResponse, error) {
	if params != nil {
		f.deletedFilters = append(f.deletedFilters, deref(params.FilterBy))
	}
	if f.deleteErr != nil {
		return &api.DeleteDocumentsResponse{HTTPResponse: httpResp(404), JSON404: &api.ApiResponse{}}, f.deleteErr
	}
	deleted := len(f.docs)
	f.docs = nil
	return &api.DeleteDocumentsResponse{
		HTTPResponse: httpResp(200),
		JSON200: &struct {
			NumDeleted int `json:"num_deleted"`
		}{NumDeleted: deleted},
	}, nil
}

// ---------- 单文档（高层 document[T] 句柄走非 WithResponse 变体） ----------

// jsonResp 构造 JSON 响应（Content-Type 必须含 json，高层句柄据此解码）。
func jsonResp(status int, body string) *http.Response {
	resp := httpResp(status)
	resp.Header = http.Header{"Content-Type": []string{"application/json"}}
	resp.Body = io.NopCloser(strings.NewReader(body))
	return resp
}

func (f *fakeAPIClient) GetDocument(_ context.Context, _ string, documentID string, _ ...api.RequestEditorFn) (*http.Response, error) {
	f.getDocumentIDs = append(f.getDocumentIDs, documentID)
	if f.getDocErr != nil {
		return jsonResp(404, `{"message":"fake get error"}`), f.getDocErr
	}
	for _, doc := range f.docs {
		if docID(doc) == documentID {
			raw, _ := json.Marshal(doc)
			return jsonResp(200, string(raw)), nil
		}
	}
	return jsonResp(404, `{"message":"Not Found"}`), nil
}

func (f *fakeAPIClient) UpdateDocument(_ context.Context, _ string, documentID string, _ *api.UpdateDocumentParams, body any, _ ...api.RequestEditorFn) (*http.Response, error) {
	patch, err := docFromAny(body)
	if err != nil {
		return nil, err
	}
	for i, doc := range f.docs {
		if docID(doc) == documentID {
			merged := make(map[string]any, len(doc)+len(patch))
			for k, v := range doc {
				merged[k] = v
			}
			for k, v := range patch {
				merged[k] = v
			}
			f.docs[i] = merged
			raw, _ := json.Marshal(merged)
			return jsonResp(200, string(raw)), nil
		}
	}
	return jsonResp(404, `{"message":"Not Found"}`), nil
}

func (f *fakeAPIClient) DeleteDocument(_ context.Context, _ string, documentID string, _ ...api.RequestEditorFn) (*http.Response, error) {
	f.deletedDocIDs = append(f.deletedDocIDs, documentID)
	if f.deleteErr != nil {
		return jsonResp(404, `{"message":"fake delete error"}`), f.deleteErr
	}
	for i, doc := range f.docs {
		if docID(doc) == documentID {
			f.docs = append(f.docs[:i], f.docs[i+1:]...)
			raw, _ := json.Marshal(doc)
			return jsonResp(200, string(raw)), nil
		}
	}
	return jsonResp(404, `{"message":"Not Found"}`), nil
}

// ---------- JSONL 导入 ----------

func (f *fakeAPIClient) ImportDocumentsWithBody(_ context.Context, _ string, _ *api.ImportDocumentsParams, _ string, body io.Reader, _ ...api.RequestEditorFn) (*http.Response, error) {
	raw, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	var docs []map[string]any
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var doc map[string]any
		if err := json.Unmarshal([]byte(line), &doc); err != nil {
			return nil, err
		}
		docs = append(docs, doc)
	}
	f.importedDocs = append(f.importedDocs, docs)

	var sb strings.Builder
	for range docs {
		if f.importSuccess {
			sb.WriteString(`{"success":true}` + "\n")
		} else {
			sb.WriteString(`{"success":false,"error":"fake import failure"}` + "\n")
		}
	}
	return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(sb.String()))}, nil
}

// ---------- 集合生命周期 ----------

func (f *fakeAPIClient) GetCollectionWithResponse(_ context.Context, collectionName string, _ ...api.RequestEditorFn) (*api.GetCollectionResponse, error) {
	f.getCollection = append(f.getCollection, collectionName)
	if f.getCollErr != nil {
		return &api.GetCollectionResponse{HTTPResponse: httpResp(500)}, f.getCollErr
	}
	if !f.collExists {
		return &api.GetCollectionResponse{HTTPResponse: httpResp(404), JSON404: &api.ApiResponse{}}, nil
	}
	var num int64 = int64(len(f.docs))
	return &api.GetCollectionResponse{
		HTTPResponse: httpResp(200),
		JSON200:      &api.CollectionResponse{Name: collectionName, NumDocuments: &num},
	}, nil
}

func (f *fakeAPIClient) CreateCollectionWithResponse(_ context.Context, body api.CreateCollectionJSONRequestBody, _ ...api.RequestEditorFn) (*api.CreateCollectionResponse, error) {
	f.createdSchema = append(f.createdSchema, &body)
	f.collExists = true
	return &api.CreateCollectionResponse{
		HTTPResponse: httpResp(201),
		JSON201:      &api.CollectionResponse{Name: body.Name},
	}, nil
}

func (f *fakeAPIClient) DeleteCollectionWithResponse(_ context.Context, collectionName string, _ ...api.RequestEditorFn) (*api.DeleteCollectionResponse, error) {
	f.deletedColls = append(f.deletedColls, collectionName)
	f.collExists = false
	return &api.DeleteCollectionResponse{
		HTTPResponse: httpResp(200),
		JSON200:      &api.CollectionResponse{Name: collectionName},
	}, nil
}

func (f *fakeAPIClient) UpdateCollectionWithResponse(_ context.Context, collectionName string, body api.UpdateCollectionJSONRequestBody, _ ...api.RequestEditorFn) (*api.UpdateCollectionResponse, error) {
	fields := len(body.Fields)
	return &api.UpdateCollectionResponse{
		HTTPResponse: httpResp(200),
		JSON200:      &api.CollectionUpdateSchema{Fields: body.Fields[:fields]},
	}, nil
}

func (f *fakeAPIClient) HealthWithResponse(context.Context, ...api.RequestEditorFn) (*api.HealthResponse, error) {
	ok := true
	return &api.HealthResponse{HTTPResponse: httpResp(200), JSON200: &api.HealthStatus{Ok: ok}}, nil
}

// ---------- 工具 ----------

func docFromAny(v any) (map[string]any, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	return doc, nil
}

func docID(doc map[string]any) string {
	v, ok := doc["id"]
	if !ok {
		return ""
	}
	switch t := v.(type) {
	case string:
		return t
	case float64:
		if t == float64(int64(t)) {
			return strconvFormatInt(int64(t))
		}
	}
	return ""
}

func strconvFormatInt(i int64) string {
	return jsonNumberString(i)
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// ---------- 组装助手 ----------

// newFakeRepo 构建绑定 fake 的仓库（集合名固定 coll）。
func newFakeRepo[ENTITY any](t *testing.T) (*fakeAPIClient, *Repository[ENTITY, ENTITY]) {
	t.Helper()
	fc := &fakeAPIClient{}
	c, err := NewClient(WithAPIClient(fc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	m := mapper.NewCopierMapper[ENTITY, ENTITY]()
	// query_by 为 Typesense 所有检索路径的前置条件（含空 q 浏览），默认注入
	return fc, NewRepository[ENTITY, ENTITY](c, "coll", m, log.GetLogger()).WithQueryBy("title")
}

// docsOf 把实体切片归一为内存文档集（测试夹具）。
func docsOf(t *testing.T, ents any) []map[string]any {
	t.Helper()
	raw, err := json.Marshal(ents)
	require.NoError(t, err)
	var docs []map[string]any
	require.NoError(t, json.Unmarshal(raw, &docs))
	return docs
}

func jsonNumberString(i int64) string {
	raw, _ := json.Marshal(i)
	return string(raw)
}
