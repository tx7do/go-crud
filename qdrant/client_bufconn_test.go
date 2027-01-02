package qdrant

import (
	"context"
	"testing"

	qdrant "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/tx7do/go-crud/vector"
)

// ─────────────────────────────────────────────────────────────────────────────
// client.go 的 gRPC 往返测试（bufconn 假服务）。
// 覆盖 CheckConnect / HasCollection / DropCollection / CreateVectorCollection /
// CreatePayloadIndex / Close 的成功与失败路径。
// ─────────────────────────────────────────────────────────────────────────────

func TestBufconn_CheckConnect(t *testing.T) {
	pts := &fakePointsServer{}
	cols := &fakeCollectionsServer{listResp: []string{"demo"}}
	c := newBufconnClient(t, pts, cols)

	// ListCollections 正常 → 探测成功。
	assert.True(t, c.CheckConnect())

	// 集合服务报错 → 探测失败（不 panic、返回 false）。
	cols.mu.Lock()
	cols.listErr = status.Errorf(codes.Unavailable, "server down")
	cols.mu.Unlock()
	assert.False(t, c.CheckConnect())
	cols.mu.Lock()
	cols.listErr = nil
	cols.mu.Unlock()
	assert.True(t, c.CheckConnect(), "error must be resettable")
}

func TestBufconn_HasCollection(t *testing.T) {
	pts := &fakePointsServer{}
	cols := &fakeCollectionsServer{}
	c := newBufconnClient(t, pts, cols)
	ctx := context.Background()

	cols.mu.Lock()
	cols.exists = true
	cols.mu.Unlock()
	ok, err := c.HasCollection(ctx, "demo")
	require.NoError(t, err)
	assert.True(t, ok)

	cols.mu.Lock()
	cols.exists = false
	cols.mu.Unlock()
	ok, err = c.HasCollection(ctx, "demo")
	require.NoError(t, err)
	assert.False(t, ok)

	// API 错误透传。
	cols.mu.Lock()
	cols.listErr = status.Errorf(codes.Internal, "exists boom")
	cols.mu.Unlock()
	_, err = c.HasCollection(ctx, "demo")
	require.Error(t, err)
	cols.mu.Lock()
	cols.listErr = nil
	cols.mu.Unlock()
}

func TestBufconn_DropCollection(t *testing.T) {
	pts := &fakePointsServer{}
	cols := &fakeCollectionsServer{}
	c := newBufconnClient(t, pts, cols)
	ctx := context.Background()

	// DropCollection：假服务回 Result=true（SDK 对 false 视为 NotFound）。
	require.NoError(t, c.DropCollection(ctx, "v1"))
	require.Len(t, cols.deleteCollReqs, 1)
	assert.Equal(t, "v1", cols.deleteCollReqs[0].GetCollectionName())

	// DropVectorCollection 是别名，同一 RPC。
	require.NoError(t, c.DropVectorCollection(ctx, "v2"))
	require.Len(t, cols.deleteCollReqs, 2)
	assert.Equal(t, "v2", cols.deleteCollReqs[1].GetCollectionName())
}

func TestBufconn_CreateVectorCollection(t *testing.T) {
	pts := &fakePointsServer{}
	cols := &fakeCollectionsServer{}
	c := newBufconnClient(t, pts, cols)
	ctx := context.Background()

	// cosine（默认度量）。
	require.NoError(t, c.CreateVectorCollection(ctx, "v1", 4, vector.MetricCosine))
	require.Len(t, cols.createReqs, 1)
	req := cols.createReqs[0]
	assert.Equal(t, "v1", req.GetCollectionName())
	assert.EqualValues(t, 4, req.GetVectorsConfig().GetParams().GetSize())
	assert.Equal(t, qdrant.Distance_Cosine, req.GetVectorsConfig().GetParams().GetDistance())

	// 空度量按 cosine 处理。
	require.NoError(t, c.CreateVectorCollection(ctx, "v2", 8, ""))
	assert.Equal(t, qdrant.Distance_Cosine, cols.createReqs[1].GetVectorsConfig().GetParams().GetDistance())

	// euclid / dot 映射。
	require.NoError(t, c.CreateVectorCollection(ctx, "v3", 4, vector.MetricEuclidean))
	assert.Equal(t, qdrant.Distance_Euclid, cols.createReqs[2].GetVectorsConfig().GetParams().GetDistance())
	require.NoError(t, c.CreateVectorCollection(ctx, "v4", 4, vector.MetricDotProduct))
	assert.Equal(t, qdrant.Distance_Dot, cols.createReqs[3].GetVectorsConfig().GetParams().GetDistance())
}

func TestBufconn_CreatePayloadIndex(t *testing.T) {
	pts := &fakePointsServer{}
	cols := &fakeCollectionsServer{}
	c := newBufconnClient(t, pts, cols)
	ctx := context.Background()

	// 关键字索引。
	require.NoError(t, c.CreatePayloadIndex(ctx, "v", "tag", PayloadIndexKeyword))
	require.Len(t, pts.fieldIndexReqs, 1)
	req := pts.fieldIndexReqs[0]
	assert.Equal(t, "v", req.GetCollectionName())
	assert.Equal(t, "tag", req.GetFieldName())
	assert.Equal(t, qdrant.FieldType_FieldTypeKeyword, req.GetFieldType())
	assert.NotNil(t, req.GetFieldIndexParams().GetKeywordIndexParams())
	assert.Nil(t, req.GetFieldIndexParams().GetIntegerIndexParams())

	// 整数索引（多租户 tenant_id 推荐实践）。
	require.NoError(t, c.CreatePayloadIndex(ctx, "v", "tenant_id", PayloadIndexInteger))
	req = pts.fieldIndexReqs[1]
	assert.Equal(t, "tenant_id", req.GetFieldName())
	assert.Equal(t, qdrant.FieldType_FieldTypeInteger, req.GetFieldType())
	assert.NotNil(t, req.GetFieldIndexParams().GetIntegerIndexParams())

	// API 错误 → ErrQueryFailed 包装。
	pts.mu.Lock()
	pts.fieldIndexErr = status.Errorf(codes.Internal, "index boom")
	pts.mu.Unlock()
	err := c.CreatePayloadIndex(ctx, "v", "f", PayloadIndexInteger)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrQueryFailed)
	assert.Contains(t, err.Error(), "index boom")
}

func TestBufconn_Close(t *testing.T) {
	pts := &fakePointsServer{}
	cols := &fakeCollectionsServer{}
	c := newBufconnClient(t, pts, cols)

	// Close 幂等：第二次返回 nil（SDK 侧 closeOnce）。
	require.NoError(t, c.Close())
	assert.NoError(t, c.Close())

	// 关闭后探测失败（连接已断）。
	assert.False(t, c.CheckConnect())
}
