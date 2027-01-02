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
	"github.com/tx7do/go-crud/viewer"
)

// ─────────────────────────────────────────────────────────────────────────────
// repository.go 的 gRPC 往返测试（bufconn 假服务，无需真实 Qdrant）。
// 覆盖 Create / BatchCreate / Get / DeleteByIDs / DeleteByFilter / Count /
// Exists / SearchByVector 的成功路径与 API 错误路径，以及请求体的关键
// 字段断言（Wait、载荷序列化、租户过滤注入、分数换算等）。
// ─────────────────────────────────────────────────────────────────────────────

// docEntity Get 路径解码断言用的普通实体（非 tenant-scoped）。
type docEntity struct {
	ID    int64
	Title string
	Emb   []float32
}

// payloadMap 便捷构造 qdrant 载荷。
func payloadMap(t *testing.T, m map[string]any) map[string]*qdrant.Value {
	t.Helper()
	pm, err := qdrant.TryValueMap(m)
	require.NoError(t, err)
	return pm
}

// ctxOf7 / ctxOf8 常用租户上下文。
func ctxOf7(t *testing.T) context.Context {
	t.Helper()
	return viewer.WithContext(context.Background(), testEnforceViewer{tid: 7})
}

func TestBufconn_Create(t *testing.T) {
	repo, pts, _ := newBufconnRepo(t)
	ctx := context.Background()

	// 成功路径：请求体断言（Wait、点结构三通道）。
	in := &guardEntity{ID: 1, Emb: []float32{0.1, 0.2}}
	created, err := repo.Create(ctx, in)
	require.NoError(t, err)
	require.NotNil(t, created)
	assert.Equal(t, in, created, "same-type mapper must round-trip entity")

	require.Len(t, pts.upsertReqs, 1)
	req := pts.upsertReqs[0]
	assert.Equal(t, "coll", req.GetCollectionName())
	assert.True(t, req.GetWait(), "Create must wait for write applied")
	require.Len(t, req.GetPoints(), 1)

	pt := req.GetPoints()[0]
	assert.EqualValues(t, 1, pt.GetId().GetNum())
	require.NotEmpty(t, pt.GetVectors().GetVector().GetDense().GetData())
	assert.InEpsilon(t, float32(0.1), pt.GetVectors().GetVector().GetDense().GetData()[0], 1e-6)
	// 非向量、非 ID 通道字段进载荷：guardEntity 的 ID 字段以 "ID" 键落载荷。
	assert.EqualValues(t, 1, pt.GetPayload()["ID"].GetIntegerValue())

	// API 错误路径：Upsert 报错 → ErrInsertFailed 包装。
	pts.upsertErr = status.Errorf(codes.Internal, "boom")
	_, err = repo.Create(ctx, in)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInsertFailed)
	assert.Contains(t, err.Error(), "boom")
}

func TestBufconn_Create_TenantEnforced(t *testing.T) {
	repo, pts, _ := newBufconnTenantRepo(t)
	ctx := ctxOf7(t)

	e := &itVecEntity{ID: 5, Title: "t5", Emb: []float32{1, 1, 1, 1}}
	e.SetTenantID(99) // 租户业务视图下必须被强制覆盖为 Viewer 租户
	created, err := repo.Create(ctx, e)
	require.NoError(t, err)
	require.NotNil(t, created.TenantID.GetTenantID())
	assert.Equal(t, int64(7), *created.TenantID.GetTenantID(), "create must force viewer tenant")

	require.Len(t, pts.upsertReqs, 1)
	pt := pts.upsertReqs[0].GetPoints()[0]
	assert.EqualValues(t, 7, pt.GetPayload()["tenant_id"].GetIntegerValue(), "payload tenant must be overridden")
	assert.Equal(t, "t5", pt.GetPayload()["Title"].GetStringValue())

	// 缺 ViewerContext：tenant-scoped 实体 fail-closed（不触网）。
	_, err = repo.Create(context.Background(), &itVecEntity{ID: 6, Emb: []float32{1, 0, 0, 0}})
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
	assert.Len(t, pts.upsertReqs, 1, "failed enforce must not reach server")
}

func TestBufconn_BatchCreate(t *testing.T) {
	repo, pts, _ := newBufconnRepo(t)
	ctx := context.Background()

	in := []*guardEntity{
		{ID: 1, Emb: []float32{1, 0}},
		{ID: 2, Emb: []float32{0, 1}},
	}
	out, err := repo.BatchCreate(ctx, in)
	require.NoError(t, err)
	require.Len(t, out, 2)
	assert.Equal(t, in, out)

	require.Len(t, pts.upsertReqs, 1)
	req := pts.upsertReqs[0]
	assert.Equal(t, "coll", req.GetCollectionName())
	assert.True(t, req.GetWait())
	require.Len(t, req.GetPoints(), 2, "batch must be a single upsert")
	assert.EqualValues(t, 1, req.GetPoints()[0].GetId().GetNum())
	assert.EqualValues(t, 2, req.GetPoints()[1].GetId().GetNum())

	// API 错误路径。
	pts.upsertErr = status.Errorf(codes.Internal, "batch boom")
	_, err = repo.BatchCreate(ctx, in)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrInsertFailed)

	// 空批量：直接返回，不触网。
	pts.upsertErr = nil
	out, err = repo.BatchCreate(ctx, nil)
	assert.NoError(t, err)
	assert.Empty(t, out)
	assert.Len(t, pts.upsertReqs, 2, "empty batch must not issue another RPC")
}

func TestBufconn_Get_NumberAndUUID(t *testing.T) {
	repo, pts, _ := newBufconnDocRepo(t)
	ctx := context.Background()

	// 数值 ID：取回 + 载荷解码回实体。
	pts.getPoints = []*qdrant.RetrievedPoint{{
		Id:      qdrant.NewIDNum(1),
		Payload: payloadMap(t, map[string]any{"ID": int64(1), "Title": "hello"}),
	}}
	got, err := repo.Get(ctx, 1)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, int64(1), got.ID)
	assert.Equal(t, "hello", got.Title)

	require.Len(t, pts.getReqs, 1)
	req := pts.getReqs[0]
	assert.Equal(t, "coll", req.GetCollectionName())
	require.Len(t, req.GetIds(), 1)
	assert.EqualValues(t, 1, req.GetIds()[0].GetNum())
	assert.True(t, req.GetWithPayload().GetEnable(), "get must fetch payload")

	// UUID ID。
	pts.getPoints = []*qdrant.RetrievedPoint{{
		Id:      qdrant.NewIDUUID("uuid-1"),
		Payload: payloadMap(t, map[string]any{"Title": "u"}),
	}}
	got, err = repo.GetByUUID(ctx, "uuid-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "u", got.Title)

	req = pts.getReqs[1]
	require.Len(t, req.GetIds(), 1)
	assert.Equal(t, "uuid-1", req.GetIds()[0].GetUuid())
}

func TestBufconn_Get_NotFoundAndErrors(t *testing.T) {
	repo, pts, _ := newBufconnDocRepo(t)
	ctx := context.Background()

	// 空结果 → ErrPointNotFound。
	pts.getPoints = nil
	_, err := repo.Get(ctx, 1)
	assert.ErrorIs(t, err, ErrPointNotFound)

	// 注：repeated message 的 nil 元素经 gRPC 序列化后成为零值对象，
	// 无法在传输层保留 nil，故 pts[0]==nil / pt==nil 的防御分支只能
	// 依赖进程内单测覆盖（如有）。

	// API 错误 → ErrQueryFailed 包装。
	pts.getErr = status.Errorf(codes.Internal, "get boom")
	_, err = repo.Get(ctx, 1)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrQueryFailed)
	assert.Contains(t, err.Error(), "get boom")
	pts.getErr = nil

	// 载荷类型与实体字段不兼容 → ErrPayloadConversion（JSON 反序列化失败）。
	pts.getPoints = []*qdrant.RetrievedPoint{{
		Id:      qdrant.NewIDNum(1),
		Payload: payloadMap(t, map[string]any{"Title": map[string]any{"nested": true}}),
	}}
	_, err = repo.Get(ctx, 1)
	assert.ErrorIs(t, err, ErrPayloadConversion)
}

func TestBufconn_Get_TenantScoping(t *testing.T) {
	repo, pts, _ := newBufconnTenantRepo(t)
	ctx7 := ctxOf7(t)

	// 本租户点可取回。
	pts.getPoints = []*qdrant.RetrievedPoint{{
		Id:      qdrant.NewIDNum(10),
		Payload: payloadMap(t, map[string]any{"ID": int64(10), "Title": "mine", "tenant_id": int64(7)}),
	}}
	got, err := repo.Get(ctx7, 10)
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "mine", got.Title)

	// 他租户点与不存在同构（存在性不泄露）。
	pts.getPoints = []*qdrant.RetrievedPoint{{
		Id:      qdrant.NewIDNum(20),
		Payload: payloadMap(t, map[string]any{"ID": int64(20), "tenant_id": int64(8)}),
	}}
	_, err = repo.Get(ctx7, 20)
	assert.ErrorIs(t, err, ErrPointNotFound)

	// 载荷缺租户标识 → 同样拒绝。
	pts.getPoints = []*qdrant.RetrievedPoint{{
		Id:      qdrant.NewIDNum(30),
		Payload: payloadMap(t, map[string]any{"ID": int64(30)}),
	}}
	_, err = repo.Get(ctx7, 30)
	assert.ErrorIs(t, err, ErrPointNotFound)

	// 平台视图放行（不校验载荷租户）。
	ctxPlat := viewer.WithContext(context.Background(), testEnforceViewer{platform: true})
	pts.getPoints = []*qdrant.RetrievedPoint{{
		Id:      qdrant.NewIDNum(20),
		Payload: payloadMap(t, map[string]any{"ID": int64(20), "tenant_id": int64(8)}),
	}}
	got, err = repo.Get(ctxPlat, 20)
	require.NoError(t, err)
	assert.NotNil(t, got)

	// 缺 ViewerContext fail-closed。
	_, err = repo.Get(context.Background(), 10)
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

func TestBufconn_DeleteByIDs(t *testing.T) {
	repo, pts, _ := newBufconnRepo(t)
	ctx := context.Background()

	// 数值 ID 删除：删除数 == 传入数。
	n, err := repo.DeleteByIDs(ctx, []int64{1, 2})
	require.NoError(t, err)
	assert.Equal(t, int64(2), n)

	require.Len(t, pts.deleteReqs, 1)
	req := pts.deleteReqs[0]
	assert.Equal(t, "coll", req.GetCollectionName())
	assert.True(t, req.GetWait())
	ids := req.GetPoints().GetPoints().GetIds()
	require.Len(t, ids, 2)
	assert.EqualValues(t, 1, ids[0].GetNum())
	assert.EqualValues(t, 2, ids[1].GetNum())

	// UUID 删除。
	n, err = repo.DeleteByUUIDs(ctx, []string{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, int64(2), n)
	ids = pts.deleteReqs[1].GetPoints().GetPoints().GetIds()
	require.Len(t, ids, 2)
	assert.Equal(t, "a", ids[0].GetUuid())
	assert.Equal(t, "b", ids[1].GetUuid())

	// 空入参：不触网。
	n, err = repo.DeleteByIDs(ctx, nil)
	assert.NoError(t, err)
	assert.Equal(t, int64(0), n)
	assert.Len(t, pts.deleteReqs, 2)

	// API 错误 → ErrDeleteFailed 包装。
	pts.deleteErr = status.Errorf(codes.Internal, "del boom")
	_, err = repo.DeleteByIDs(ctx, []int64{1})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrDeleteFailed)
	assert.Contains(t, err.Error(), "del boom")
}

func TestBufconn_DeleteByIDs_TenantFiltered(t *testing.T) {
	repo, pts, _ := newBufconnTenantRepo(t)
	ctx7 := ctxOf7(t)

	// 取回三个候选点：本租户 / 他租户 / 无租户标识。
	pts.getPoints = []*qdrant.RetrievedPoint{
		{Id: qdrant.NewIDNum(10), Payload: payloadMap(t, map[string]any{"tenant_id": int64(7)})},
		{Id: qdrant.NewIDNum(20), Payload: payloadMap(t, map[string]any{"tenant_id": int64(8)})},
		{Id: qdrant.NewIDNum(30), Payload: payloadMap(t, map[string]any{"other": "x"})},
	}
	n, err := repo.DeleteByIDs(ctx7, []int64{10, 20, 30})
	require.NoError(t, err)
	assert.Equal(t, int64(1), n, "only same-tenant point is deletable")

	// 删除 RPC 只含过滤后的本租户点。
	require.Len(t, pts.deleteReqs, 1)
	ids := pts.deleteReqs[0].GetPoints().GetPoints().GetIds()
	require.Len(t, ids, 1)
	assert.EqualValues(t, 10, ids[0].GetNum())

	// 先取回后删：Get 带 WithPayload。
	require.Len(t, pts.getReqs, 1)
	assert.True(t, pts.getReqs[0].GetWithPayload().GetEnable())

	// 全为他租户点：0 删除且不发起删除 RPC。
	pts.getPoints = []*qdrant.RetrievedPoint{
		{Id: qdrant.NewIDNum(20), Payload: payloadMap(t, map[string]any{"tenant_id": int64(8)})},
	}
	n, err = repo.DeleteByIDs(ctx7, []int64{20})
	require.NoError(t, err)
	assert.Equal(t, int64(0), n)
	assert.Len(t, pts.deleteReqs, 1, "no deletable points must skip the delete RPC")

	// 取回失败 → ErrQueryFailed 包装。
	pts.getPoints = nil
	pts.getErr = status.Errorf(codes.Internal, "filter get boom")
	_, err = repo.DeleteByIDs(ctx7, []int64{10})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrQueryFailed)

	// 缺 ViewerContext fail-closed（不触网）。
	pts.getErr = nil
	_, err = repo.DeleteByIDs(context.Background(), []int64{10})
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

func TestBufconn_DeleteByFilter(t *testing.T) {
	repo, pts, _ := newBufconnRepo(t)
	ctx := context.Background()

	orig := &qdrant.Filter{Must: []*qdrant.Condition{qdrant.NewMatchKeyword("k", "v")}}

	// 成功路径：先计数后删除，返回计数值。
	pts.countValue = 5
	n, err := repo.DeleteByFilter(ctx, orig)
	require.NoError(t, err)
	assert.Equal(t, int64(5), n, "delete-by-filter returns the pre-count")

	// 计数请求：非 scoped 实体透传原 Filter（gRPC 序列化后为深拷贝，
	// proto 内部状态字段不可比，用文本形式等值断言），Exact=true。
	require.Len(t, pts.countReqs, 1)
	assert.Equal(t, orig.String(), pts.countReqs[0].GetFilter().String())
	assert.True(t, pts.countReqs[0].GetExact())

	// 删除请求：Filter 选择器 + Wait。
	require.Len(t, pts.deleteReqs, 1)
	assert.Equal(t, orig.String(), pts.deleteReqs[0].GetPoints().GetFilter().String())
	assert.True(t, pts.deleteReqs[0].GetWait())

	// 删除失败 → ErrDeleteFailed 包装。
	pts.deleteErr = status.Errorf(codes.Internal, "delboom")
	_, err = repo.DeleteByFilter(ctx, orig)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrDeleteFailed)
	pts.deleteErr = nil

	// 计数失败 → ErrCountFailed 包装。
	pts.countErr = status.Errorf(codes.Internal, "cntboom")
	_, err = repo.DeleteByFilter(ctx, orig)
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrCountFailed)
	pts.countErr = nil
	assert.Len(t, pts.deleteReqs, 2, "count failure must abort before delete")
}

func TestBufconn_DeleteByFilter_TenantInjected(t *testing.T) {
	repo, pts, _ := newBufconnTenantRepo(t)
	ctx7 := ctxOf7(t)

	orig := &qdrant.Filter{Should: []*qdrant.Condition{qdrant.NewMatchKeyword("tag", "x")}}
	pts.countValue = 2
	n, err := repo.DeleteByFilter(ctx7, orig)
	require.NoError(t, err)
	assert.Equal(t, int64(2), n)

	// 注入后的 Filter：原条件整体包装为 Must[0]，tenant_id 匹配为 Must[1]
	// （gRPC 序列化后为深拷贝，等值断言）。
	cf := pts.countReqs[0].GetFilter()
	require.NotNil(t, cf)
	require.Len(t, cf.GetMust(), 2)
	assert.Equal(t, orig.String(), cf.GetMust()[0].GetFilter().String())
	assert.EqualValues(t, 7, cf.GetMust()[1].GetField().GetMatch().GetInteger())

	// 删除请求使用同一注入后的 Filter。
	df := pts.deleteReqs[0].GetPoints().GetFilter()
	require.NotNil(t, df)
	require.Len(t, df.GetMust(), 2)
	assert.EqualValues(t, 7, df.GetMust()[1].GetField().GetMatch().GetInteger())
}

func TestBufconn_Count_Exists(t *testing.T) {
	repo, pts, _ := newBufconnRepo(t)
	ctx := context.Background()

	pts.countValue = 3
	n, err := repo.Count(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(3), n)

	require.Len(t, pts.countReqs, 1)
	req := pts.countReqs[0]
	assert.Equal(t, "coll", req.GetCollectionName())
	assert.Nil(t, req.GetFilter())
	assert.True(t, req.GetExact())

	// Exists：计数 >0 / ==0 / 失败 三分支。
	ok, err := repo.Exists(ctx, nil)
	require.NoError(t, err)
	assert.True(t, ok)

	pts.countValue = 0
	ok, err = repo.Exists(ctx, nil)
	require.NoError(t, err)
	assert.False(t, ok)

	pts.countErr = status.Errorf(codes.Internal, "count boom")
	_, err = repo.Count(ctx, nil)
	assert.ErrorIs(t, err, ErrCountFailed)
	ok, err = repo.Exists(ctx, nil)
	assert.ErrorIs(t, err, ErrCountFailed)
	assert.False(t, ok)
}

func TestBufconn_Count_TenantInjected(t *testing.T) {
	repo, pts, _ := newBufconnTenantRepo(t)
	ctx7 := ctxOf7(t)

	// Filter 为 nil：租户视图下注入 tenant_id 匹配（nil → 仅 tenant 条件）。
	pts.countValue = 3
	_, err := repo.Count(ctx7, nil)
	require.NoError(t, err)
	cf := pts.countReqs[0].GetFilter()
	require.NotNil(t, cf)
	require.Len(t, cf.GetMust(), 1)
	assert.Equal(t, "tenant_id", cf.GetMust()[0].GetField().GetKey())
	assert.EqualValues(t, 7, cf.GetMust()[0].GetField().GetMatch().GetInteger())

	// 平台视图不注入。
	ctxPlat := viewer.WithContext(context.Background(), testEnforceViewer{platform: true})
	_, err = repo.Count(ctxPlat, nil)
	require.NoError(t, err)
	assert.Nil(t, pts.countReqs[1].GetFilter())
}

func TestBufconn_SearchByVector(t *testing.T) {
	repo, pts, _ := newBufconnDocRepo(t)
	ctx := context.Background()

	// 脚本化命中。
	// 注：repeated message 的 nil 元素经 gRPC 序列化后成为零值对象，
	// 无法传输 nil，故 SearchByVector 的 pt==nil 防御分支不可经传输层触达。
	pts.scored = []*qdrant.ScoredPoint{
		{Id: qdrant.NewIDNum(1), Score: 0.9, Payload: payloadMap(t, map[string]any{"ID": int64(1), "Title": "a"})},
		{Id: qdrant.NewIDNum(3), Score: 0.05, Payload: payloadMap(t, map[string]any{"ID": int64(3), "Title": "c"})},
	}

	res, err := repo.SearchByVector(ctx, &vector.Query{
		Field:  "e",
		Vector: []float32{1, 0},
		TopK:   10,
	})
	require.NoError(t, err)
	require.Len(t, res.Hits, 2)
	assert.Equal(t, int64(2), res.Total)
	// Cosine：分数直接透传。
	assert.InDelta(t, 0.9, res.Hits[0].Score, 1e-6)
	assert.Equal(t, int64(1), res.Hits[0].Value.ID)
	assert.InDelta(t, 0.05, res.Hits[1].Score, 1e-6)
	assert.Equal(t, "c", res.Hits[1].Value.Title)

	// 请求体断言。
	require.Len(t, pts.queryReqs, 1)
	req := pts.queryReqs[0]
	assert.Equal(t, "coll", req.GetCollectionName())
	assert.EqualValues(t, 10, req.GetLimit())
	assert.True(t, req.GetWithPayload().GetEnable())
	assert.InEpsilon(t, float32(1), req.GetQuery().GetNearest().GetDense().GetData()[0], 1e-6)
	assert.Nil(t, req.GetFilter(), "nil filter stays unset")
	assert.Nil(t, req.GetParams(), "unset NumCandidates keeps server default")

	// MinScore 在统一分数空间客户端过滤（不透传 ScoreThreshold）。
	res, err = repo.SearchByVector(ctx, &vector.Query{
		Field: "e", Vector: []float32{1, 0}, TopK: 10, MinScore: 0.5,
	})
	require.NoError(t, err)
	require.Len(t, res.Hits, 1)
	assert.InDelta(t, 0.9, res.Hits[0].Score, 1e-6)
	require.Len(t, pts.queryReqs, 2)
	assert.Empty(t, pts.queryReqs[1].GetScoreThreshold(), "MinScore must not be passed through")

	// NumCandidates → HnswEf。
	_, err = repo.SearchByVector(ctx, &vector.Query{
		Field: "e", Vector: []float32{1, 0}, TopK: 5, NumCandidates: 64,
	})
	require.NoError(t, err)
	last := pts.queryReqs[len(pts.queryReqs)-1]
	assert.EqualValues(t, 64, last.GetParams().GetHnswEf())

	// Euclid：距离换算 score = 1/(1+d)。
	pts.scored = []*qdrant.ScoredPoint{
		{Id: qdrant.NewIDNum(1), Score: 3.0, Payload: payloadMap(t, map[string]any{"ID": int64(1)})},
	}
	res, err = repo.SearchByVector(ctx, &vector.Query{
		Field: "e", Vector: []float32{1, 0}, TopK: 5, Metric: vector.MetricEuclidean,
	})
	require.NoError(t, err)
	require.Len(t, res.Hits, 1)
	assert.InDelta(t, 0.25, res.Hits[0].Score, 1e-9)

	// 非 *qdrant.Filter 的 Filter：类型断言失败 → 无 Filter（不报错）。
	res, err = repo.SearchByVector(ctx, &vector.Query{
		Field: "e", Vector: []float32{1, 0}, TopK: 5, Filter: "not-a-filter",
	})
	require.NoError(t, err)
	assert.NotNil(t, res)
	last = pts.queryReqs[len(pts.queryReqs)-1]
	assert.Nil(t, last.GetFilter())

	// API 错误 → ErrVectorSearchFailed 包装。
	pts.queryErr = status.Errorf(codes.Internal, "query boom")
	_, err = repo.SearchByVector(ctx, &vector.Query{Field: "e", Vector: []float32{1}, TopK: 1})
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrVectorSearchFailed)
	assert.Contains(t, err.Error(), "query boom")
	pts.queryErr = nil

	// 非法查询（TopK<=0）→ ErrInvalidVectorQuery。
	_, err = repo.SearchByVector(ctx, &vector.Query{Field: "e", Vector: []float32{1}, TopK: 0})
	assert.ErrorIs(t, err, ErrInvalidVectorQuery)

	// 命中载荷与实体不兼容 → ErrPayloadConversion。
	pts.scored = []*qdrant.ScoredPoint{
		{Id: qdrant.NewIDNum(1), Score: 0.9, Payload: payloadMap(t, map[string]any{"Title": map[string]any{"x": 1}})},
	}
	_, err = repo.SearchByVector(ctx, &vector.Query{Field: "e", Vector: []float32{1, 0}, TopK: 5})
	assert.ErrorIs(t, err, ErrPayloadConversion)
}

func TestBufconn_SearchByVector_TenantDefense(t *testing.T) {
	repo, pts, _ := newBufconnTenantRepo(t)
	ctx7 := ctxOf7(t)

	// 服务端注入 tenant_id Filter；客户端再按载荷租户纵深防御：
	// 本租户命中保留，他租户/无租户命中静默剔除。
	pts.scored = []*qdrant.ScoredPoint{
		{Id: qdrant.NewIDNum(1), Score: 0.9, Payload: payloadMap(t, map[string]any{"ID": int64(1), "tenant_id": int64(7)})},
		{Id: qdrant.NewIDNum(2), Score: 0.8, Payload: payloadMap(t, map[string]any{"ID": int64(2), "tenant_id": int64(8)})},
		{Id: qdrant.NewIDNum(3), Score: 0.7, Payload: payloadMap(t, map[string]any{"ID": int64(3)})},
	}

	res, err := repo.SearchByVector(ctx7, &vector.Query{Field: "e", Vector: []float32{1, 0}, TopK: 10})
	require.NoError(t, err)
	require.Len(t, res.Hits, 1, "foreign-tenant hits must be silently dropped")
	assert.Equal(t, int64(1), res.Hits[0].Value.ID)
	assert.Equal(t, int64(1), res.Total)

	// 请求 Filter 已注入 tenant_id。
	f := pts.queryReqs[0].GetFilter()
	require.NotNil(t, f)
	require.Len(t, f.GetMust(), 1)
	assert.EqualValues(t, 7, f.GetMust()[0].GetField().GetMatch().GetInteger())

	// 缺 ViewerContext fail-closed。
	_, err = repo.SearchByVector(context.Background(), &vector.Query{Field: "e", Vector: []float32{1}, TopK: 1})
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

// TestBufconn_RepositoryGuards 带真实客户端的参数守卫分支（守卫在触网前返回）。
func TestBufconn_RepositoryGuards(t *testing.T) {
	repo, pts, _ := newBufconnRepo(t)
	tenantRepo, tenantPts, _ := newBufconnTenantRepo(t)
	ctx := context.Background()

	// Create：nil DTO。
	_, err := repo.Create(ctx, nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.Empty(t, pts.upsertReqs, "guard must not reach server")

	// Create / BatchCreate：实体缺向量字段 → ErrInvalidRequest。
	_, err = tenantRepo.Create(ctxOf7(t), &itVecEntity{ID: 1, Emb: nil})
	assert.ErrorIs(t, err, ErrInvalidRequest)
	_, err = tenantRepo.BatchCreate(ctxOf7(t), []*itVecEntity{{ID: 1}})
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.Empty(t, tenantPts.upsertReqs)

	// BatchCreate：租户实体缺 ViewerContext → fail-closed。
	_, err = tenantRepo.BatchCreate(ctx, []*itVecEntity{{ID: 1, Emb: []float32{1}}})
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
	assert.Empty(t, tenantPts.upsertReqs)

	// DeleteByFilter：nil Filter 必须显式拒绝。
	_, err = repo.DeleteByFilter(ctx, nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.Empty(t, pts.deleteReqs)

	// DeleteByFilter / Count / SearchByVector：租户实体缺 ViewerContext。
	_, err = tenantRepo.DeleteByFilter(ctx, &qdrant.Filter{})
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
	_, err = tenantRepo.Count(ctx, nil)
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
	_, err = tenantRepo.SearchByVector(ctx, &vector.Query{Field: "e", Vector: []float32{1}, TopK: 1})
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
	assert.Empty(t, tenantPts.deleteReqs)
	assert.Empty(t, tenantPts.countReqs)
	assert.Empty(t, tenantPts.queryReqs)
}
