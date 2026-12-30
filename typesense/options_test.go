package typesense

// options.go / client.go 构造路径的离线测试。

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-wind/log"

	sdk "github.com/typesense/typesense-go/v4/typesense"

	api "github.com/typesense/typesense-go/v4/typesense/api"
)

func TestClientOptions(t *testing.T) {
	hc := &http.Client{Timeout: time.Second}
	c, err := NewClient(
		WithHost("http://typesense.internal:8108"),
		WithNearestNode("http://nearest:8108"),
		WithAPIKey("devkey"),
		WithNumRetries(3),
		WithRetryInterval(time.Millisecond*200),
		WithHealthcheckInterval(time.Second*2),
		WithConnectionTimeout(time.Second*5),
		WithCustomHTTPClient(hc),
		WithLogger(log.GetLogger()),
		WithHost(""),              // 空串不覆盖
		WithNumRetries(0),         // 非法值忽略
		WithRetryInterval(0),      // 同上
		WithLogger(nil),           // nil 安全
		WithCustomHTTPClient(nil), // nil 安全
	)
	require.NoError(t, err)
	t.Cleanup(c.Close)

	assert.Equal(t, "http://typesense.internal:8108", c.host)
	assert.Equal(t, "http://nearest:8108", c.nearestNode)
	assert.Equal(t, "devkey", c.apiKey)
	assert.Equal(t, 3, c.numRetries)
	assert.Equal(t, time.Millisecond*200, c.retryInterval)
	assert.Equal(t, time.Second*2, c.healthcheckIntval)
	assert.Equal(t, time.Second*5, c.connectionTimeout)
	assert.Same(t, hc, c.httpClient)
}

func TestNewClient_NodesMode(t *testing.T) {
	// 多节点模式：WithNodes 优先于 WithHost
	c, err := NewClient(
		WithNodes([]string{"http://n1:8108", "http://n2:8108", ""}),
		WithHost("http://ignored:8108"),
	)
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Equal(t, []string{"http://n1:8108", "http://n2:8108"}, c.nodes)

}

func TestNewClient_WithHostEmpty(t *testing.T) {
	// 默认 host（无 WithHost 选项）
	c, err := NewClient()
	require.NoError(t, err)
	t.Cleanup(c.Close)
	assert.Equal(t, DefaultHost, c.host)
}

func TestClient_CreateDocument(t *testing.T) {
	fc := &fakeAPIClient{}
	c, err := NewClient(WithAPIClient(fc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	ctx := context.Background()

	doc, err := c.CreateDocument(ctx, "coll", map[string]any{"id": 1, "title": "x"})
	require.NoError(t, err)
	require.NotNil(t, doc)
	require.Len(t, fc.createdDocs, 1)
	assert.Empty(t, fc.upsertedDocs) // Create 不走 upsert 动作

	// Create 冲突 → ErrDocumentConflict
	fc2 := &fakeAPIClient{}
	fc2.createErr = &sdk.HTTPError{Status: 409, Body: []byte(`{"message":"already exists"}`)}
	c2, err := NewClient(WithAPIClient(fc2))
	require.NoError(t, err)
	t.Cleanup(c2.Close)
	_, err = c2.CreateDocument(ctx, "coll", map[string]any{"id": 1})
	assert.ErrorIs(t, err, ErrDocumentConflict)
}

func TestClient_NilClose(t *testing.T) {
	var nilClient *Client
	nilClient.Close() // 不 panic
}

func TestPatchToMap_Variants(t *testing.T) {
	// JSON 字符串 / 字节
	m, err := patchToMap(`{"c":3}`)
	require.NoError(t, err)
	assert.Equal(t, float64(3), m["c"])

	m, err = patchToMap([]byte(`{"d":4}`))
	require.NoError(t, err)
	assert.Equal(t, float64(4), m["d"])

	// 非法 JSON 字符串 / 字节
	_, err = patchToMap("{bad")
	assert.ErrorIs(t, err, ErrInvalidRequest)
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
}

func TestHitTenantID_Types(t *testing.T) {
	// 各形态的 tenant_id 值解析
	tid, ok := hitTenantID(map[string]any{"tenant_id": float64(7)})
	require.True(t, ok)
	assert.Equal(t, int64(7), tid)

	tid, ok = hitTenantID(map[string]any{"tenant_id": int64(9)})
	require.True(t, ok)
	assert.Equal(t, int64(9), tid)

	tid, ok = hitTenantID(map[string]any{"tenant_id": int(11)})
	require.True(t, ok)
	assert.Equal(t, int64(11), tid)

	// 负值 / 类型不符 / 缺失 → 无租户标识
	_, ok = hitTenantID(map[string]any{"tenant_id": float64(-1)})
	assert.False(t, ok)
	_, ok = hitTenantID(map[string]any{"tenant_id": "7"})
	assert.False(t, ok)
	_, ok = hitTenantID(map[string]any{"tenant_id": nil})
	assert.False(t, ok)
	_, ok = hitTenantID(map[string]any{})
	assert.False(t, ok)
}

func TestSearchOption_GroupBy(t *testing.T) {
	qb := &api.SearchCollectionParams{}
	WithGroupBy([]string{"status"}, 5)(qb)
	require.NotNil(t, qb.GroupBy)
	assert.Equal(t, "status", *qb.GroupBy)
	require.NotNil(t, qb.GroupLimit)
	assert.Equal(t, 5, *qb.GroupLimit)

	WithGroupBy(nil, 0)(qb)
	assert.Nil(t, qb.GroupBy)
}

func TestSearchOption_WithQueryByEmpty(t *testing.T) {
	qb := &api.SearchCollectionParams{}
	WithQueryBy()(qb) // 空列表 → 不设置
	assert.Nil(t, qb.QueryBy)
}
