package opensearch

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/vector"
)

// ---------------------------------------------------------------------------
// Fake transport: every request is answered from a scripted queue, so the
// whole client surface runs without a cluster (mirrors the elasticsearch
// elasticsearch_client_faket_test.go pattern).
// ---------------------------------------------------------------------------

type fakeOSResponse struct {
	status int
	body   string
}

type fakeOSTransport struct {
	mu        sync.Mutex
	responses []fakeOSResponse
	requests  []*http.Request
	bodies    []string // 按请求顺序记录的请求体（RoundTrip 时读出并回填）
	err       error    // when set, RoundTrip fails instead of answering
}

func (f *fakeOSTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, r)
	if r.Body != nil {
		raw, _ := io.ReadAll(r.Body)
		_ = r.Body.Close()
		f.bodies = append(f.bodies, string(raw))
		r.Body = io.NopCloser(strings.NewReader(string(raw)))
	} else {
		f.bodies = append(f.bodies, "")
	}
	if f.err != nil {
		return nil, f.err
	}
	if len(f.responses) == 0 {
		return nil, errors.New("fake transport: no scripted response for " + r.Method + " " + r.URL.Path)
	}
	fr := f.responses[0]
	f.responses = f.responses[1:]
	return &http.Response{
		StatusCode: fr.status,
		Body:       io.NopCloser(strings.NewReader(fr.body)),
		Header: http.Header{
			"Content-Type": []string{"application/json"},
		},
		Request: r,
	}, nil
}

func (f *fakeOSTransport) enqueue(status int, body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.responses = append(f.responses, fakeOSResponse{status: status, body: body})
}

func (f *fakeOSTransport) lastMethod() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		return ""
	}
	return f.requests[len(f.requests)-1].Method
}

// lastPath 返回最近一次请求的 URL 路径。
func (f *fakeOSTransport) lastPath() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		return ""
	}
	return f.requests[len(f.requests)-1].URL.Path
}

// lastRequestBody 返回最近一次请求的请求体（RoundTrip 时读出并回填，不影响后续处理）。
func (f *fakeOSTransport) lastRequestBody() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.bodies) == 0 {
		return ""
	}
	return f.bodies[len(f.bodies)-1]
}

const (
	okOSBody         = `{"acknowledged":true}`
	searchResultBody = `{"took":1,"timed_out":false,"hits":{"total":{"value":1,"relation":"eq"},"hits":[{"_index":"user","_id":"1","_score":1,"_source":{"name":"alice"}}]}}`
	osErrorBody      = `{"error":{"type":"illegal_argument_exception","reason":"boom"},"status":500}`
	osNotFoundBody   = `{"error":{"type":"document_missing_exception","reason":"nope"},"status":404}`
)

func newFakeOSClient(t *testing.T) (*Client, *fakeOSTransport) {
	t.Helper()
	ft := &fakeOSTransport{}
	c, err := NewOpenSearchClient(
		WithAddresses("http://fake.local:9200"),
		WithTransport(ft),
		WithDisableRetry(true),
		WithMaxRetries(1),
	)
	require.NoError(t, err)
	return c, ft
}

func fakePagingRequest(page, size uint32) *paginationV1.PagingRequest {
	return &paginationV1.PagingRequest{Page: &page, PageSize: &size}
}

func TestCheckConnectStatus_Fake(t *testing.T) {
	// nil embedded client reports false without touching the network
	bare := &Client{}
	assert.False(t, bare.CheckConnectStatus(context.Background()))

	// happy path parses the server version
	c, ft := newFakeOSClient(t)
	ft.enqueue(200, `{"version":{"number":"2.19.0"},"cluster_name":"t"}`)
	assert.True(t, c.CheckConnectStatus(context.Background()))

	// server-side error reports false
	ft.enqueue(500, osErrorBody)
	assert.False(t, c.CheckConnectStatus(context.Background()))

	// transport level failure reports false
	ft2 := &fakeOSTransport{err: errors.New("dial fail")}
	c2, err := NewOpenSearchClient(WithAddresses("http://fake.local:9200"), WithTransport(ft2))
	require.NoError(t, err)
	assert.False(t, c2.CheckConnectStatus(context.Background()))
}

func TestIndexLifecycle_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// create on a fresh index: HEAD 404 then PUT ok
	ft.enqueue(404, "")
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.CreateIndex(ctx, "user", UserMapping, ""))

	// create on an existing index fails fast
	ft.enqueue(200, "")
	assert.ErrorIs(t, c.CreateIndex(ctx, "user", UserMapping, ""), ErrIndexAlreadyExists)

	// create failure maps to ErrCreateIndex
	ft.enqueue(404, "")
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.CreateIndex(ctx, "user", UserMapping, ""), ErrCreateIndex)

	// delete on an existing index
	ft.enqueue(200, "")
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.DeleteIndex(ctx, "user"))

	// delete on a missing index
	ft.enqueue(404, "")
	assert.ErrorIs(t, c.DeleteIndex(ctx, "user"), ErrIndexNotFound)

	// delete failure maps to ErrDeleteIndex
	ft.enqueue(200, "")
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.DeleteIndex(ctx, "user"), ErrDeleteIndex)

	// index existence probe itself
	ft.enqueue(200, "")
	ok, err := c.IndexExists(ctx, "user")
	assert.NoError(t, err)
	assert.True(t, ok)
	ft.enqueue(404, "")
	ok, err = c.IndexExists(ctx, "user")
	assert.NoError(t, err)
	assert.False(t, ok)

	// index state operations
	for name, call := range map[string]func() error{
		"open":    func() error { return c.OpenIndex(ctx, "user") },
		"close":   func() error { return c.CloseIndex(ctx, "user") },
		"flush":   func() error { return c.FlushIndex(ctx, "user") },
		"refresh": func() error { return c.RefreshIndex(ctx, "user") },
	} {
		ft.enqueue(200, okOSBody)
		assert.NoError(t, call(), name)
		ft.enqueue(500, osErrorBody)
		assert.Error(t, call(), name)
	}
}

func TestDocumentCRUD_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// insert with explicit id and with auto id
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.InsertDocument(ctx, "user", "1", map[string]any{"name": "alice"}))
	assert.Equal(t, http.MethodPut, ft.lastMethod())
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.InsertDocument(ctx, "user", "", map[string]any{"name": "bob"}))

	// insert conflict
	ft.enqueue(409, osNotFoundBody)
	assert.ErrorIs(t, c.InsertDocument(ctx, "user", "1", map[string]any{}), ErrDocumentConflict)

	// insert failure
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.InsertDocument(ctx, "user", "1", map[string]any{}), ErrInsertDocument)

	// get document decodes _source into the output value
	ft.enqueue(200, `{"_index":"user","_id":"1","found":true,"_source":{"name":"alice"}}`)
	var out map[string]any
	assert.NoError(t, c.GetDocument(ctx, "user", "1", []string{"name"}, &out))
	assert.Equal(t, "alice", out["name"])

	// get missing document
	ft.enqueue(404, osNotFoundBody)
	assert.ErrorIs(t, c.GetDocument(ctx, "user", "404", nil, &out), ErrDocumentNotFound)

	// get failure
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.GetDocument(ctx, "user", "1", nil, &out), ErrGetDocument)

	// get document decode failure (target cannot hold the source)
	ft.enqueue(200, `{"_index":"user","_id":"2","found":true,"_source":{"name":"bob"}}`)
	var scalar int
	assert.Error(t, c.GetDocument(ctx, "user", "2", nil, &scalar))

	// update document (with and without empty pk guard)
	assert.ErrorIs(t, c.UpdateDocument(ctx, "user", "", map[string]any{"age": 1}), ErrDocumentNotFound)
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.UpdateDocument(ctx, "user", "1", map[string]any{"age": 1}))
	ft.enqueue(404, osNotFoundBody)
	assert.ErrorIs(t, c.UpdateDocument(ctx, "user", "1", map[string]any{"age": 2}), ErrDocumentNotFound)
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.UpdateDocument(ctx, "user", "1", map[string]any{"age": 3}), ErrUpdateDocument)

	// delete document
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.DeleteDocument(ctx, "user", "1"))
	ft.enqueue(404, osNotFoundBody)
	assert.ErrorIs(t, c.DeleteDocument(ctx, "user", "404"), ErrDocumentNotFound)
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.DeleteDocument(ctx, "user", "1"), ErrDeleteDocument)

	// update by query / delete by query
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.UpdateByQuery(ctx, "user", `{"query":{"match_all":{}}}`))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.UpdateByQuery(ctx, "user", `{}`), ErrUpdateDocument)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.DeleteByQuery(ctx, "user", `{"query":{"match_all":{}}}`))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.DeleteByQuery(ctx, "user", `{}`), ErrDeleteDocument)
}

func bulkOKBody(n int) string {
	var b strings.Builder
	b.WriteString(`{"took":1,"errors":false,"items":[`)
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(`{"index":{"_id":"x","status":201}}`)
	}
	b.WriteString("]}")
	return b.String()
}

func TestBatchInsertDocument_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// success with ids: metadata lines carry _index/_id
	ft.enqueue(200, bulkOKBody(2))
	assert.NoError(t, c.BatchInsertDocument(ctx, "user", []any{map[string]any{"a": 1}, map[string]any{"b": 2}}, []string{"1", "2"}))
	assert.Equal(t, http.MethodPost, ft.lastMethod())
	assert.Contains(t, ft.lastRequestBody(), `"index"`)
	assert.Contains(t, ft.lastRequestBody(), `"_id":"1"`)

	// success with auto ids
	ft.enqueue(200, bulkOKBody(1))
	assert.NoError(t, c.BatchInsertDocument(ctx, "user", []any{map[string]any{"a": 1}}, nil))

	// API level error
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.BatchInsertDocument(ctx, "user", []any{map[string]any{}}, nil), ErrBatchInsertDocument)

	// unmarshalable items are skipped (documenting current lenient behaviour)
	ft.enqueue(200, bulkOKBody(1))
	assert.NoError(t, c.BatchInsertDocument(ctx, "user", []any{make(chan int), map[string]any{"a": 1}}, nil))
}

func TestMultiGet_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// empty and blank-only inputs short-circuit
	res, err := c.MultiGet(ctx, "user", nil, nil)
	assert.NoError(t, err)
	assert.Nil(t, res)
	res, err = c.MultiGet(ctx, "user", []string{"", ""}, nil)
	assert.NoError(t, err)
	assert.Nil(t, res)

	ft.enqueue(200, `{"docs":[{"found":true,"_source":{"name":"alice"}},{"found":false}]}`)
	res, err = c.MultiGet(ctx, "user", []string{"1", "2"}, []string{"name"})
	assert.NoError(t, err)
	require.Len(t, res, 2)
	assert.JSONEq(t, `{"name":"alice"}`, string(res[0]))
	assert.Nil(t, res[1])

	// blank ids keep their slot nil while found docs align by request order
	ft.enqueue(200, `{"docs":[{"found":true,"_source":{"name":"carol"}}]}`)
	res, err = c.MultiGet(ctx, "user", []string{"", "3"}, nil)
	assert.NoError(t, err)
	assert.Nil(t, res[0])
	assert.JSONEq(t, `{"name":"carol"}`, string(res[1]))

	// server error maps to ErrGetDocument
	ft.enqueue(500, osErrorBody)
	_, err = c.MultiGet(ctx, "user", []string{"1"}, nil)
	assert.ErrorIs(t, err, ErrGetDocument)

	// transport failure surfaces raw
	ft.err = errors.New("dial fail")
	defer func() { ft.err = nil }()
	_, err = c.MultiGet(ctx, "user", []string{"1"}, nil)
	assert.Error(t, err)
}

func TestBatchUpdateDeleteDocument_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// ids length mismatch
	assert.Error(t, c.BatchUpdateDocument(ctx, "user", []any{map[string]any{}}, []string{"1", "2"}))

	// items without ids are skipped entirely
	err := c.BatchUpdateDocument(ctx, "user", []any{map[string]any{}, map[string]any{}}, nil)
	if err == nil || !strings.Contains(err.Error(), "no valid documents to update") {
		t.Fatalf("expected no-valid-documents error, got %v", err)
	}

	// blank-only ids -> nothing to delete
	err = c.BatchDeleteDocument(ctx, "user", []string{"", ""})
	if err == nil || !strings.Contains(err.Error(), "no valid ids to delete") {
		t.Fatalf("expected no-valid-ids error, got %v", err)
	}

	// update success
	ft.enqueue(200, bulkOKBody(1))
	assert.NoError(t, c.BatchUpdateDocument(ctx, "user", []any{map[string]any{"age": 2}}, []string{"1"}))
	assert.Contains(t, ft.lastRequestBody(), `"update"`)

	// delete success
	ft.enqueue(200, bulkOKBody(1))
	assert.NoError(t, c.BatchDeleteDocument(ctx, "user", []string{"1"}))
	assert.Contains(t, ft.lastRequestBody(), `"delete"`)

	// API level errors map to ErrBatchInsertDocument
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.BatchUpdateDocument(ctx, "user", []any{map[string]any{}}, []string{"1"}), ErrBatchInsertDocument)
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.BatchDeleteDocument(ctx, "user", []string{"1"}), ErrBatchInsertDocument)

	// transport failure surfaces raw
	ft.err = errors.New("dial fail")
	assert.Error(t, c.BatchUpdateDocument(ctx, "user", []any{map[string]any{}}, []string{"1"}))
	assert.Error(t, c.BatchDeleteDocument(ctx, "user", []string{"1"}))
	ft.err = nil
}

func TestSearchVariants_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// Search with paging
	ft.enqueue(200, searchResultBody)
	sr, err := c.Search(ctx, "user", fakePagingRequest(1, 10))
	require.NoError(t, err)
	assert.Equal(t, 1, sr.Hits.Total.Value)
	require.Len(t, sr.Hits.Hits, 1)
	assert.JSONEq(t, `{"name":"alice"}`, string(sr.Hits.Hits[0].Source))

	// Search with offset/limit and order-by string
	offset, limit := uint64(5), uint32(20)
	orderBy := "name asc"
	req := &paginationV1.PagingRequest{Offset: &offset, Limit: &limit, OrderBy: &orderBy}
	ft.enqueue(200, searchResultBody)
	sr, err = c.Search(ctx, "user", req)
	assert.NoError(t, err)
	assert.NotNil(t, sr)

	// Search with token + no paging cap
	token := "tok"
	noPaging := true
	req = &paginationV1.PagingRequest{Token: &token, Offset: &offset, NoPaging: &noPaging}
	ft.enqueue(200, searchResultBody)
	sr, err = c.Search(ctx, "user", req)
	assert.NoError(t, err)
	assert.NotNil(t, sr)

	// Search with structured sorting and field mask
	req = &paginationV1.PagingRequest{
		Sorting:   []*paginationV1.Sorting{{Field: "name", Direction: paginationV1.Sorting_DESC}},
		FieldMask: &fieldmaskpb.FieldMask{Paths: []string{"name"}},
	}
	ft.enqueue(200, searchResultBody)
	sr, err = c.Search(ctx, "user", req)
	assert.NoError(t, err)
	assert.NotNil(t, sr)

	// search API error
	ft.enqueue(500, osErrorBody)
	_, err = c.Search(ctx, "user", fakePagingRequest(1, 10))
	assert.ErrorIs(t, err, ErrSearchDocument)

	// transport failure
	ft.err = errors.New("dial fail")
	_, err = c.Search(ctx, "user", fakePagingRequest(1, 10))
	assert.Error(t, err)
	ft.err = nil

	// SearchWithBody
	ft.enqueue(200, searchResultBody)
	sr, err = c.SearchWithBody(ctx, "user", map[string]any{"query": map[string]any{"match_all": map[string]any{}}})
	assert.NoError(t, err)
	assert.NotNil(t, sr)
	ft.enqueue(500, osErrorBody)
	_, err = c.SearchWithBody(ctx, "user", map[string]any{})
	assert.ErrorIs(t, err, ErrSearchDocument)

	// SearchWithHighlight: sort asc/desc, source fields, highlight
	ft.enqueue(200, searchResultBody)
	sr, err = c.SearchWithHighlight(ctx, "user",
		map[string]any{"match_all": map[string]any{}},
		map[string]any{"fields": []string{"name"}},
		[]string{"name"},
		map[string]bool{"name": true, "age": false},
		0, 10,
	)
	assert.NoError(t, err)
	assert.NotNil(t, sr)
	ft.enqueue(500, osErrorBody)
	_, err = c.SearchWithHighlight(ctx, "user",
		map[string]any{"match_all": map[string]any{}}, nil, nil, nil, 0, 10)
	assert.ErrorIs(t, err, ErrSearchDocument)

	// Count
	ft.enqueue(200, `{"count":7}`)
	n, err := c.Count(ctx, "user", map[string]any{"query": map[string]any{"match_all": map[string]any{}}})
	assert.NoError(t, err)
	assert.EqualValues(t, 7, n)
	ft.enqueue(200, `{"count":0}`)
	n, err = c.Count(ctx, "user", nil)
	assert.NoError(t, err)
	assert.Zero(t, n)
	ft.enqueue(500, osErrorBody)
	_, err = c.Count(ctx, "user", nil)
	assert.ErrorIs(t, err, ErrSearchDocument)

	// scroll APIs
	ft.enqueue(200, searchResultBody)
	sr, err = c.SearchScroll(ctx, "scroll-1", "1m")
	assert.NoError(t, err)
	assert.NotNil(t, sr)
	ft.enqueue(500, osErrorBody)
	_, err = c.SearchScroll(ctx, "scroll-1", "1m")
	assert.ErrorIs(t, err, ErrSearchDocument)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.ClearScroll(ctx, "scroll-1"))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.ClearScroll(ctx, "scroll-1"), ErrSearchDocument)
}

func TestSQLPaths_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	sqlOKBody := `{"schema":[{"name":"name","type":"string"}],"datarows":[["alice"]],"total":1,"size":1,"status":200}`

	// SearchBySQL happy path hits the SQL plugin endpoint
	ft.enqueue(200, sqlOKBody)
	sqlRes, err := c.SearchBySQL(ctx, "SELECT name FROM user")
	require.NoError(t, err)
	assert.Equal(t, "name", sqlRes.Schema[0].Name)
	assert.Contains(t, ft.lastPath(), "_plugins/_sql")
	assert.Equal(t, http.MethodPost, ft.lastMethod())

	// SearchBySQL API error
	ft.enqueue(400, `{"error":"bad sql"}`)
	_, err = c.SearchBySQL(ctx, "SELECT boom")
	assert.ErrorIs(t, err, ErrSearchDocument)

	// SearchBySQL transport failure
	ft.err = errors.New("dial fail")
	_, err = c.SearchBySQL(ctx, "SELECT 1")
	assert.Error(t, err)
	ft.err = nil

	// SearchBySQLTo maps schema+datarows onto the target slice
	type row struct {
		Name string `json:"name"`
	}
	ft.enqueue(200, sqlOKBody)
	var rows []row
	assert.NoError(t, c.SearchBySQLTo(ctx, "SELECT name FROM user", &rows))
	require.Len(t, rows, 1)
	assert.Equal(t, "alice", rows[0].Name)

	// SQLToDSL returns the translated DSL body
	ft.enqueue(200, `{"query":{"match_all":{}}}`)
	dsl, err := c.SQLToDSL(ctx, "SELECT * FROM user")
	require.NoError(t, err)
	assert.NotNil(t, dsl["query"])
	assert.Contains(t, ft.lastPath(), "_sql/translate")

	ft.err = errors.New("dial fail")
	_, err = c.SQLToDSL(ctx, "SELECT 1")
	assert.Error(t, err)
	ft.err = nil

	// SearchBySQLWithHighlight injects highlight config and searches the index
	ft.enqueue(200, `{"query":{"match_all":{}}}`)
	ft.enqueue(200, searchResultBody)
	sr, err := c.SearchBySQLWithHighlight(ctx, "user", "SELECT * FROM user", []string{"name"})
	require.NoError(t, err)
	assert.NotNil(t, sr)
	assert.Contains(t, ft.lastPath(), "/user/_search")
	// 高亮配置出现在搜索请求体中
	assert.Contains(t, ft.lastRequestBody(), `"highlight"`)

	// SearchBySQLWithHighlight without highlight fields skips the injection
	ft.enqueue(200, `{"query":{"match_all":{}}}`)
	ft.enqueue(200, searchResultBody)
	sr, err = c.SearchBySQLWithHighlight(ctx, "user", "SELECT * FROM user", nil)
	assert.NoError(t, err)
	assert.NotNil(t, sr)
	assert.NotContains(t, ft.lastRequestBody(), `"highlight"`)

	// SQLToDSL failure propagates
	ft.err = errors.New("dial fail")
	_, err = c.SearchBySQLWithHighlight(ctx, "user", "SELECT 1", nil)
	assert.Error(t, err)
	ft.err = nil

	// decode failure on the search step
	ft.enqueue(200, `{"query":{}}`)
	ft.enqueue(200, "not-json")
	_, err = c.SearchBySQLWithHighlight(ctx, "user", "SELECT * FROM user", nil)
	assert.Error(t, err)

	// QueryWithSQLPagination: SQL 分页路径
	ft.enqueue(200, sqlOKBody)
	sqlRes, err = c.QueryWithSQLPagination(ctx, "user", fakePagingRequest(1, 10))
	assert.NoError(t, err)
	assert.NotNil(t, sqlRes)

	// QueryWithSQLPaginationTo maps onto the target slice
	ft.enqueue(200, sqlOKBody)
	var rows2 []row
	assert.NoError(t, c.QueryWithSQLPaginationTo(ctx, "user", fakePagingRequest(1, 10), &rows2))
	require.Len(t, rows2, 1)
	assert.Equal(t, "alice", rows2[0].Name)
}

func TestTemplatesAndISMPolicies_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// index template
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.CreateIndexTemplate(ctx, "tpl", `{}`))
	assert.Contains(t, ft.lastPath(), "_index_template/tpl")
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.CreateIndexTemplate(ctx, "tpl", `{}`), ErrCreateTemplate)

	ft.enqueue(200, "")
	ok, err := c.ExistsIndexTemplate(ctx, "tpl")
	assert.NoError(t, err)
	assert.True(t, ok)
	ft.enqueue(404, "")
	ok, err = c.ExistsIndexTemplate(ctx, "tpl")
	assert.NoError(t, err)
	assert.False(t, ok)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.DeleteIndexTemplate(ctx, "tpl"))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.DeleteIndexTemplate(ctx, "tpl"), ErrDeleteTemplate)

	// component template
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.CreateComponentTemplate(ctx, "ct", `{}`))
	assert.Contains(t, ft.lastPath(), "_component_template/ct")
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.CreateComponentTemplate(ctx, "ct", `{}`), ErrCreateTemplate)

	ft.enqueue(200, "")
	ok, err = c.ExistsComponentTemplate(ctx, "ct")
	assert.NoError(t, err)
	assert.True(t, ok)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.DeleteComponentTemplate(ctx, "ct"))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.DeleteComponentTemplate(ctx, "ct"), ErrDeleteTemplate)

	// ISM policies go through the raw Stream path
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.CreateISMPolicy(ctx, "pol", `{"policy":{}}`))
	assert.Contains(t, ft.lastPath(), "_plugins/_ism/policies/pol")
	ft.enqueue(400, osErrorBody)
	assert.ErrorIs(t, c.CreateISMPolicy(ctx, "pol", `{}`), ErrCreateISMPolicy)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.DeleteISMPolicy(ctx, "pol"))
	ft.enqueue(400, osErrorBody)
	assert.ErrorIs(t, c.DeleteISMPolicy(ctx, "pol"), ErrDeleteISMPolicy)

	ft.enqueue(200, `{"policy":{"id":"pol"}}`)
	pol, err := c.GetISMPolicy(ctx, "pol")
	require.NoError(t, err)
	assert.NotNil(t, pol["policy"])
	ft.enqueue(400, osErrorBody)
	_, err = c.GetISMPolicy(ctx, "pol")
	assert.ErrorIs(t, err, ErrRequestFailed)

	// transport failures on Stream-based paths
	ft.err = errors.New("dial fail")
	assert.Error(t, c.CreateISMPolicy(ctx, "pol", `{}`))
	assert.Error(t, c.DeleteISMPolicy(ctx, "pol"))
	_, err = c.GetISMPolicy(ctx, "pol")
	assert.Error(t, err)
	ft.err = nil

	// ISM 错误体不是合法 JSON 时透传解析错误
	ft.enqueue(400, "not-json")
	assert.Error(t, c.CreateISMPolicy(ctx, "pol", `{}`))
	ft.enqueue(400, "not-json")
	_, err = c.GetISMPolicy(ctx, "pol")
	assert.Error(t, err)
}

func TestMappingSettingsAlias_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// mapping
	ft.enqueue(200, `{"user":{"mappings":{}}}`)
	m, err := c.GetMapping(ctx, "user")
	assert.NoError(t, err)
	assert.NotNil(t, m)
	ft.enqueue(500, osErrorBody)
	_, err = c.GetMapping(ctx, "user")
	assert.ErrorIs(t, err, ErrGetDocument)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.PutMapping(ctx, "user", UserMapping))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.PutMapping(ctx, "user", UserMapping), ErrCreateIndex)

	// settings
	ft.enqueue(200, `{"user":{"settings":{}}}`)
	s, err := c.GetSettings(ctx, "user")
	assert.NoError(t, err)
	assert.NotNil(t, s)
	ft.enqueue(500, osErrorBody)
	_, err = c.GetSettings(ctx, "user")
	assert.ErrorIs(t, err, ErrGetDocument)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.PutSettings(ctx, "user", `{"number_of_replicas":1}`))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.PutSettings(ctx, "user", `{}`), ErrCreateIndex)

	// aliases
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.CreateAlias(ctx, "user-alias", "user", `{}`))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.CreateAlias(ctx, "user-alias", "user", `{}`), ErrCreateIndex)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.DeleteAlias(ctx, "user-alias", "user"))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.DeleteAlias(ctx, "user-alias", "user"), ErrDeleteIndex)

	ft.enqueue(200, `{"user":{"aliases":{"user-alias":{}}}}`)
	aliases, err := c.GetAlias(ctx, "user-alias")
	assert.NoError(t, err)
	assert.NotNil(t, aliases)
	ft.enqueue(500, osErrorBody)
	_, err = c.GetAlias(ctx, "user-alias")
	assert.ErrorIs(t, err, ErrGetDocument)

	ft.enqueue(200, "")
	exists, err := c.ExistsAlias(ctx, "user-alias")
	assert.NoError(t, err)
	assert.True(t, exists)
	ft.enqueue(404, "")
	exists, err = c.ExistsAlias(ctx, "user-alias")
	assert.NoError(t, err)
	assert.False(t, exists)
}

func TestClusterAndSnapshot_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// cluster level
	ft.enqueue(200, `{"status":"green"}`)
	h, err := c.ClusterHealth(ctx)
	assert.NoError(t, err)
	assert.Equal(t, "green", h["status"])
	ft.enqueue(500, osErrorBody)
	_, err = c.ClusterHealth(ctx)
	assert.ErrorIs(t, err, ErrRequestFailed)

	ft.enqueue(200, `{"cluster_name":"os","version":{"number":"2.19.0"}}`)
	info, err := c.ClusterInfo(ctx)
	assert.NoError(t, err)
	assert.Equal(t, "os", info["cluster_name"])
	ft.enqueue(500, osErrorBody)
	_, err = c.ClusterInfo(ctx)
	assert.ErrorIs(t, err, ErrRequestFailed)

	// snapshot repositories
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.CreateSnapshotRepository(ctx, "repo", `{"type":"fs"}`))
	assert.Contains(t, ft.lastPath(), "_snapshot/repo")
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.CreateSnapshotRepository(ctx, "repo", `{}`), ErrRequestFailed)

	ft.enqueue(200, `{"repo":{"type":"fs"}}`)
	repo, err := c.GetSnapshotRepository(ctx, "repo")
	assert.NoError(t, err)
	assert.NotNil(t, repo)
	ft.enqueue(500, osErrorBody)
	_, err = c.GetSnapshotRepository(ctx, "repo")
	assert.ErrorIs(t, err, ErrRequestFailed)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.DeleteSnapshotRepository(ctx, "repo"))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.DeleteSnapshotRepository(ctx, "repo"), ErrRequestFailed)

	// snapshots
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.CreateSnapshot(ctx, "repo", "snap", `{"indices":"user"}`))
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.CreateSnapshot(ctx, "repo", "snap", ""))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.CreateSnapshot(ctx, "repo", "snap", `{}`), ErrRequestFailed)

	ft.enqueue(200, `{"snapshots":[{"snapshot":"snap"}]}`)
	snap, err := c.GetSnapshot(ctx, "repo", "snap")
	assert.NoError(t, err)
	assert.NotNil(t, snap)
	ft.enqueue(500, osErrorBody)
	_, err = c.GetSnapshot(ctx, "repo", "snap")
	assert.ErrorIs(t, err, ErrRequestFailed)

	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.DeleteSnapshot(ctx, "repo", "snap"))
	ft.enqueue(500, osErrorBody)
	assert.ErrorIs(t, c.DeleteSnapshot(ctx, "repo", "snap"), ErrRequestFailed)

	// transport failure on a Do-based path surfaces raw
	ft.err = errors.New("dial fail")
	_, err = c.ClusterHealth(ctx)
	assert.Error(t, err)
	ft.err = nil
}

func TestPartialFailureError_Format(t *testing.T) {
	e := &PartialFailureError{Total: 3, Failed: 1, FailedIDs: []string{"a"}}
	msg := e.Error()
	assert.Contains(t, msg, "1/3")
	assert.Contains(t, msg, "a")
}

func TestVectorSearch_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// CreateVectorIndex: HEAD 404 then PUT ok（复用 CreateIndex 流程）
	ft.enqueue(404, "")
	ft.enqueue(200, okOSBody)
	assert.NoError(t, c.CreateVectorIndex(ctx, "docs", "embedding", 3, vector.MetricCosine))
	// mapping 里带 knn_vector 与 space_type，settings 开 index.knn
	assert.Contains(t, ft.lastRequestBody(), "knn_vector")
	assert.Contains(t, ft.lastRequestBody(), "cosinesimil")

	// 非法入参在映射构建阶段即失败
	assert.ErrorIs(t, c.CreateVectorIndex(ctx, "docs", "", 3, vector.MetricCosine), ErrInvalidRequest)
	assert.ErrorIs(t, c.CreateVectorIndex(ctx, "docs", "embedding", 0, vector.MetricCosine), ErrInvalidRequest)
	_, _, err := BuildKnnVectorMapping("embedding", 3, "unknown")
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// KnnSearch happy path（含 filter 与 min_score）
	ft.enqueue(200, searchResultBody)
	resp, err := c.KnnSearch(ctx, "docs", &vector.Query{
		Field:    "embedding",
		Vector:   []float32{1, 0, 0},
		TopK:     5,
		Filter:   map[string]any{"term": map[string]any{"tenant_id": "t1"}},
		MinScore: 0.5,
	})
	require.NoError(t, err)
	assert.Equal(t, 1, resp.Hits.Total.Value)
	// 查询体里应含 knn/filter/min_score/size
	assert.Contains(t, ft.lastRequestBody(), `"knn"`)
	assert.Contains(t, ft.lastRequestBody(), `"filter"`)
	assert.Contains(t, ft.lastRequestBody(), `"min_score":0.5`)
	assert.Contains(t, ft.lastRequestBody(), `"size":5`)

	// 校验失败短路
	_, err = c.KnnSearch(ctx, "docs", &vector.Query{TopK: 5})
	assert.ErrorIs(t, err, ErrInvalidVectorQuery)

	// body 已含 query 子句时拒绝静默覆盖
	_, err = c.SearchWithKnn(ctx, "docs", map[string]any{"query": map[string]any{}}, &vector.Query{
		Field: "embedding", Vector: []float32{1}, TopK: 1,
	})
	if err == nil || !strings.Contains(err.Error(), "already contains query") {
		t.Fatalf("expected query-conflict error, got %v", err)
	}

	// 搜索 API 失败映射到 ErrVectorSearch
	ft.enqueue(500, osErrorBody)
	_, err = c.KnnSearch(ctx, "docs", &vector.Query{Field: "embedding", Vector: []float32{1}, TopK: 1})
	assert.ErrorIs(t, err, ErrVectorSearch)

	// 传输失败透传原始错误
	ft.err = errors.New("dial fail")
	_, err = c.KnnSearch(ctx, "docs", &vector.Query{Field: "embedding", Vector: []float32{1}, TopK: 1})
	assert.Error(t, err)
	ft.err = nil
}

func TestToVectorResult_FromFake(t *testing.T) {
	// nil 输入返回 nil
	assert.Nil(t, ToVectorResult[map[string]any](nil))

	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	// total 缺失时回退为命中数
	ft.enqueue(200, `{"took":1,"hits":{"total":{"value":0,"relation":"eq"},"hits":[`+
		`{"_index":"docs","_id":"1","_score":0.87,"_source":{"name":"alice"}},`+
		`{"_index":"docs","_id":"2","_score":0.42}]}}`)
	sr, err := c.Search(ctx, "docs", fakePagingRequest(1, 10))
	require.NoError(t, err)
	res := ToVectorResult[map[string]any](sr)
	require.NotNil(t, res)
	assert.EqualValues(t, 2, res.Total)
	require.Len(t, res.Hits, 2)
	assert.InDelta(t, 0.87, res.Hits[0].Score, 1e-6)
	assert.Equal(t, "alice", res.Hits[0].Value["name"])
	// 无 _source 的命中反序列化为零值
	var empty map[string]any
	assert.Equal(t, empty, res.Hits[1].Value)
}

func TestQueryWithSQLPagination_Variants_Fake(t *testing.T) {
	ctx := context.Background()
	c, ft := newFakeOSClient(t)

	sqlOKBody := `{"schema":[{"name":"name","type":"string"}],"datarows":[["alice"]],"total":1}`

	type row struct {
		Name string `json:"name"`
	}

	// offset/limit 变体
	offset, limit := uint64(10), uint32(5)
	ft.enqueue(200, sqlOKBody)
	var rows []row
	assert.NoError(t, c.QueryWithSQLPaginationTo(ctx, "user",
		&paginationV1.PagingRequest{Offset: &offset, Limit: &limit}, &rows))
	require.Len(t, rows, 1)

	// token 变体 + 结构化排序 + 字段白名单
	token := "tok"
	req := &paginationV1.PagingRequest{
		Token:     &token,
		Offset:    &offset,
		Sorting:   []*paginationV1.Sorting{{Field: "name", Direction: paginationV1.Sorting_ASC}},
		FieldMask: &fieldmaskpb.FieldMask{Paths: []string{"name"}},
	}
	ft.enqueue(200, sqlOKBody)
	res, err := c.QueryWithSQLPagination(ctx, "user", req)
	assert.NoError(t, err)
	assert.NotNil(t, res)

	// no_paging 兜底上限
	noPaging := true
	ft.enqueue(200, sqlOKBody)
	res, err = c.QueryWithSQLPagination(ctx, "user", &paginationV1.PagingRequest{NoPaging: &noPaging})
	assert.NoError(t, err)
	assert.NotNil(t, res)

	// 非法 Query JSON 转换失败 -> ErrInvalidFilter
	ft.enqueue(200, sqlOKBody)
	_, err = c.QueryWithSQLPagination(ctx, "user", &paginationV1.PagingRequest{
		Page: ptrUint32(1), PageSize: ptrUint32(10),
		FilteringType: &paginationV1.PagingRequest_Query{Query: "{invalid json"},
	})
	assert.ErrorIs(t, err, ErrInvalidFilter)
}

func ptrUint32(v uint32) *uint32 { return &v }
