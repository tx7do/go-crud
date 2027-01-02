package qdrant

import (
	"context"
	"net"
	"sync"
	"testing"

	qdrant "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

// ─────────────────────────────────────────────────────────────────────────────
// 进程内 bufconn 假 Qdrant 服务。
//
// 目的：不打真实 Qdrant 进程，覆盖 repository.go / client.go 中所有 gRPC
// 往返路径（成功 + API 错误）。注入方式：
//   - SDK 的 qdrant.Config.GrpcOptions 追加在最后（用户显式选项优先级最高），
//     故以 grpc.WithContextDialer 把传输层拨号改接到 bufconn listener；
//   - Host 须为 IP 直字面量（127.0.0.1）：gRPC 的 dns 解析器对 IP 不发起
//     查询，配合自定义 dialer 即可零网络往返；
//   - PoolSize=1 单连接，SkipCompatibilityCheck 保持 false——版本探测会
//     打到假服务的 HealthCheck（返回 1.21.0 与客户端同版本，无告警），
//     顺带让每次用例启动即验证链路连通。
//
// 行为脚本化：各 *Err 字段非 nil 时对应 RPC 直接回错误；getPoints / scored /
// countValue 脚本化成功响应；收到的请求按序记录在 *Reqs 供断言。
//
// 注：Points 服务与 Collections 服务各有同名 Delete RPC，签名不同，
// 故拆为两个 server 结构分别注册。
// ─────────────────────────────────────────────────────────────────────────────

// fakePointsServer Points 服务的假实现（仓库面用到的方法）。
type fakePointsServer struct {
	qdrant.UnimplementedPointsServer

	mu sync.Mutex

	// 错误注入。
	upsertErr     error
	getErr        error
	deleteErr     error
	countErr      error
	queryErr      error
	fieldIndexErr error

	// 脚本化成功响应。
	getPoints  []*qdrant.RetrievedPoint // Get 返回的点列表（可含 nil 元素）
	scored     []*qdrant.ScoredPoint    // Query 返回的命中列表（可含 nil 元素）
	countValue uint64                   // Count 返回的计数

	// 请求记录（按调用顺序追加）。
	upsertReqs     []*qdrant.UpsertPoints
	getReqs        []*qdrant.GetPoints
	deleteReqs     []*qdrant.DeletePoints
	countReqs      []*qdrant.CountPoints
	queryReqs      []*qdrant.QueryPoints
	fieldIndexReqs []*qdrant.CreateFieldIndexCollection
}

func (s *fakePointsServer) Upsert(_ context.Context, req *qdrant.UpsertPoints) (*qdrant.PointsOperationResponse, error) {
	s.mu.Lock()
	s.upsertReqs = append(s.upsertReqs, req)
	s.mu.Unlock()
	if s.upsertErr != nil {
		return nil, s.upsertErr
	}
	return &qdrant.PointsOperationResponse{
		Result: &qdrant.UpdateResult{Status: qdrant.UpdateStatus_Completed},
	}, nil
}

func (s *fakePointsServer) Get(_ context.Context, req *qdrant.GetPoints) (*qdrant.GetResponse, error) {
	s.mu.Lock()
	s.getReqs = append(s.getReqs, req)
	s.mu.Unlock()
	if s.getErr != nil {
		return nil, s.getErr
	}
	return &qdrant.GetResponse{Result: s.getPoints}, nil
}

func (s *fakePointsServer) Delete(_ context.Context, req *qdrant.DeletePoints) (*qdrant.PointsOperationResponse, error) {
	s.mu.Lock()
	s.deleteReqs = append(s.deleteReqs, req)
	s.mu.Unlock()
	if s.deleteErr != nil {
		return nil, s.deleteErr
	}
	return &qdrant.PointsOperationResponse{
		Result: &qdrant.UpdateResult{Status: qdrant.UpdateStatus_Completed},
	}, nil
}

func (s *fakePointsServer) Count(_ context.Context, req *qdrant.CountPoints) (*qdrant.CountResponse, error) {
	s.mu.Lock()
	s.countReqs = append(s.countReqs, req)
	s.mu.Unlock()
	if s.countErr != nil {
		return nil, s.countErr
	}
	return &qdrant.CountResponse{Result: &qdrant.CountResult{Count: s.countValue}}, nil
}

func (s *fakePointsServer) Query(_ context.Context, req *qdrant.QueryPoints) (*qdrant.QueryResponse, error) {
	s.mu.Lock()
	s.queryReqs = append(s.queryReqs, req)
	s.mu.Unlock()
	if s.queryErr != nil {
		return nil, s.queryErr
	}
	return &qdrant.QueryResponse{Result: s.scored}, nil
}

func (s *fakePointsServer) CreateFieldIndex(_ context.Context, req *qdrant.CreateFieldIndexCollection) (*qdrant.PointsOperationResponse, error) {
	s.mu.Lock()
	s.fieldIndexReqs = append(s.fieldIndexReqs, req)
	s.mu.Unlock()
	if s.fieldIndexErr != nil {
		return nil, s.fieldIndexErr
	}
	return &qdrant.PointsOperationResponse{
		Result: &qdrant.UpdateResult{Status: qdrant.UpdateStatus_Completed},
	}, nil
}

// fakeCollectionsServer Collections 与 Qdrant 服务的假实现。
type fakeCollectionsServer struct {
	qdrant.UnimplementedCollectionsServer
	qdrant.UnimplementedQdrantServer

	mu       sync.Mutex
	listErr  error // List / CollectionExists 共用的错误注入
	exists   bool  // CollectionExists 的脚本化应答
	listResp []string

	createReqs     []*qdrant.CreateCollection
	deleteCollReqs []*qdrant.DeleteCollection
}

func (s *fakeCollectionsServer) List(_ context.Context, _ *qdrant.ListCollectionsRequest) (*qdrant.ListCollectionsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listErr != nil {
		return nil, s.listErr
	}
	resp := &qdrant.ListCollectionsResponse{}
	for _, name := range s.listResp {
		resp.Collections = append(resp.Collections, &qdrant.CollectionDescription{Name: name})
	}
	return resp, nil
}

func (s *fakeCollectionsServer) CollectionExists(_ context.Context, req *qdrant.CollectionExistsRequest) (*qdrant.CollectionExistsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listErr != nil {
		return nil, s.listErr
	}
	return &qdrant.CollectionExistsResponse{Result: &qdrant.CollectionExists{Exists: s.exists}}, nil
}

func (s *fakeCollectionsServer) Create(_ context.Context, req *qdrant.CreateCollection) (*qdrant.CollectionOperationResponse, error) {
	s.mu.Lock()
	s.createReqs = append(s.createReqs, req)
	s.mu.Unlock()
	return &qdrant.CollectionOperationResponse{Result: true}, nil
}

func (s *fakeCollectionsServer) Delete(_ context.Context, req *qdrant.DeleteCollection) (*qdrant.CollectionOperationResponse, error) {
	s.mu.Lock()
	s.deleteCollReqs = append(s.deleteCollReqs, req)
	s.mu.Unlock()
	return &qdrant.CollectionOperationResponse{Result: true}, nil
}

func (s *fakeCollectionsServer) HealthCheck(_ context.Context, _ *qdrant.HealthCheckRequest) (*qdrant.HealthCheckReply, error) {
	return &qdrant.HealthCheckReply{Title: "qdrant-fake", Version: "1.21.0"}, nil
}

// ─────────────────────────────────────────────────────────────────────────────
// 组装：bufconn gRPC 服务 + 经 WithQdrantClient 注入的仓库客户端。
// ─────────────────────────────────────────────────────────────────────────────

// newBufconnClient 起一个进程内假 Qdrant gRPC 服务并返回接通的仓库客户端。
func newBufconnClient(t *testing.T, pts *fakePointsServer, cols *fakeCollectionsServer) *Client {
	t.Helper()

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	qdrant.RegisterPointsServer(gs, pts)
	qdrant.RegisterCollectionsServer(gs, cols)
	qdrant.RegisterQdrantServer(gs, cols)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	sdkCli, err := qdrant.NewClient(&qdrant.Config{
		Host:     "127.0.0.1", // IP 直字面量：dns 解析器不发起查询，传输层由 dialer 接管
		Port:     6334,
		PoolSize: 1,
		GrpcOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = sdkCli.Close() })

	c, err := NewClient(WithQdrantClient(sdkCli))
	require.NoError(t, err)
	require.True(t, c.CheckConnect(), "bufconn fake server must be reachable")
	return c
}

// newBufconnRepo 返回接通假服务的仓库与假服务（便于逐用例脚本化）。
func newBufconnRepo(t *testing.T) (*Repository[guardEntity, guardEntity], *fakePointsServer, *fakeCollectionsServer) {
	t.Helper()
	pts := &fakePointsServer{}
	cols := &fakeCollectionsServer{listResp: []string{"demo"}}
	c := newBufconnClient(t, pts, cols)
	m := mapper.NewCopierMapper[guardEntity, guardEntity]()
	return NewRepository[guardEntity, guardEntity](c, "coll", m, log.GetLogger()), pts, cols
}

// newBufconnDocRepo 同上，但用含字符串字段的普通实体（载荷解码断言用）。
func newBufconnDocRepo(t *testing.T) (*Repository[docEntity, docEntity], *fakePointsServer, *fakeCollectionsServer) {
	t.Helper()
	pts := &fakePointsServer{}
	cols := &fakeCollectionsServer{listResp: []string{"demo"}}
	c := newBufconnClient(t, pts, cols)
	m := mapper.NewCopierMapper[docEntity, docEntity]()
	return NewRepository[docEntity, docEntity](c, "coll", m, log.GetLogger()), pts, cols
}

// newBufconnTenantRepo 同上，但用 tenant-scoped 实体（嵌入 mixin.TenantID）。
func newBufconnTenantRepo(t *testing.T) (*Repository[itVecEntity, itVecEntity], *fakePointsServer, *fakeCollectionsServer) {
	t.Helper()
	pts := &fakePointsServer{}
	cols := &fakeCollectionsServer{listResp: []string{"demo"}}
	c := newBufconnClient(t, pts, cols)
	m := mapper.NewCopierMapper[itVecEntity, itVecEntity]()
	return NewRepository[itVecEntity, itVecEntity](c, "coll", m, log.GetLogger()), pts, cols
}
