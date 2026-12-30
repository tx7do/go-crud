package chroma

// fake client 离线测试：chroma.Client / chroma.Collection 均为 SDK 接口，
// 伪造实现只覆写用到的方法（未覆盖方法一旦被调用即 panic，测试仅触达覆盖面）。
// 网络相关的集成链路另见 client_test.go 的 KRATOS_IT 门禁测试。

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	chroma "github.com/amikos-tech/chroma-go/pkg/api/v2"
	"github.com/amikos-tech/chroma-go/pkg/embeddings"

	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-wind/log"

	"github.com/tx7do/go-crud/chroma/mixin"
	"github.com/tx7do/go-crud/vector"
	"github.com/tx7do/go-crud/viewer"
)

// ---------- 测试实体 ----------

// cEntity 嵌入 TenantID mixin 的 tenant-scoped 实体（向量 + 文档 + 元数据）。
type cEntity struct {
	ID       string    `json:"id"`
	Title    string    `json:"title"`
	Status   string    `json:"status,omitempty"`
	Document string    `json:"document" chroma:"document"`
	Emb      []float32 `chroma:"embedding"`
	mixin.TenantID
}

// cPlainEntity 非 tenant-scoped 实体（无 mixin）。
type cPlainEntity struct {
	ID       string `json:"id"`
	Title    string `json:"title"`
	Document string `json:"document" chroma:"document"`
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

// ccCtx7 租户 7 业务视图；ccCtxPlatform 平台视图。
var (
	ccCtx7        = viewer.WithContext(context.Background(), testEnforceViewer{tid: 7})
	ccCtxPlatform = viewer.WithContext(context.Background(), testEnforceViewer{platform: true})
)

// ---------- fake 实现 ----------

// fakeCollection 集合操作替身：内存记录集 + 捕获面 + 回放面。
type fakeCollection struct {
	chroma.Collection

	// 捕获面
	upsertCalls [][]chroma.DocumentID
	addCalls    [][]chroma.DocumentID
	updateCalls [][]chroma.DocumentID
	deleteIDs   [][]chroma.DocumentID
	deleteWhere chroma.WhereFilter
	queryCalls  []queryCapture
	countCalls  int

	// 回放面
	rows      []RecordRow
	getErr    error
	addErr    error
	upsertErr error
	queryRes  *chroma.QueryResultImpl
	queryErr  error
	count     int
}

type queryCapture struct {
	vectors [][]float32
	topK    int
}

func (f *fakeCollection) Add(_ context.Context, opts ...chroma.CollectionAddOption) error {
	op := &chroma.CollectionAddOp{}
	for _, o := range opts {
		if err := o.ApplyToAdd(op); err != nil {
			return err
		}
	}
	f.addCalls = append(f.addCalls, op.Ids)
	if f.addErr != nil {
		return f.addErr
	}
	return nil
}

func (f *fakeCollection) Upsert(_ context.Context, opts ...chroma.CollectionAddOption) error {
	op := &chroma.CollectionAddOp{}
	for _, o := range opts {
		if err := o.ApplyToAdd(op); err != nil {
			return err
		}
	}
	f.upsertCalls = append(f.upsertCalls, op.Ids)
	if f.upsertErr != nil {
		return f.upsertErr
	}
	return nil
}

func (f *fakeCollection) Update(_ context.Context, opts ...chroma.CollectionUpdateOption) error {
	op := &chroma.CollectionUpdateOp{}
	for _, o := range opts {
		if err := o.ApplyToUpdate(op); err != nil {
			return err
		}
	}
	f.updateCalls = append(f.updateCalls, op.Ids)
	return nil
}

func (f *fakeCollection) Delete(_ context.Context, opts ...chroma.CollectionDeleteOption) error {
	op := &chroma.CollectionDeleteOp{}
	for _, o := range opts {
		if err := o.ApplyToDelete(op); err != nil {
			return err
		}
	}
	f.deleteIDs = append(f.deleteIDs, op.Ids)
	f.rows = nil
	return nil
}

func (f *fakeCollection) Count(context.Context) (int, error) {
	f.countCalls++
	return f.count, nil
}

func (f *fakeCollection) Get(_ context.Context, opts ...chroma.CollectionGetOption) (chroma.GetResult, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	hits := make([]chroma.DocumentID, 0, len(f.rows))
	docs := make(chroma.Documents, 0, len(f.rows))
	mds := make(chroma.DocumentMetadatas, 0, len(f.rows))
	for i := range f.rows {
		hits = append(hits, chroma.DocumentID(f.rows[i].ID))
		docs = append(docs, &chroma.TextDocument{Content: f.rows[i].Text})
		dm, err := chroma.NewDocumentMetadataFromMap(f.rows[i].Metadata)
		if err != nil {
			return nil, err
		}
		mds = append(mds, dm)
	}
	return &chroma.GetResultImpl{
		Ids:       hits,
		Documents: docs,
		Metadatas: mds,
	}, nil
}

func (f *fakeCollection) Query(_ context.Context, opts ...chroma.CollectionQueryOption) (chroma.QueryResult, error) {
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	if f.queryRes != nil {
		return f.queryRes, nil
	}
	hits := make([]chroma.DocumentID, 0, len(f.rows))
	docs := make(chroma.Documents, 0, len(f.rows))
	mds := make(chroma.DocumentMetadatas, 0, len(f.rows))
	dists := make(embeddings.Distances, 0, len(f.rows))
	for i := range f.rows {
		hits = append(hits, chroma.DocumentID(f.rows[i].ID))
		docs = append(docs, &chroma.TextDocument{Content: f.rows[i].Text})
		dm, err := chroma.NewDocumentMetadataFromMap(f.rows[i].Metadata)
		if err != nil {
			return nil, err
		}
		mds = append(mds, dm)
		dists = append(dists, embeddings.Distance(0.1*float32(i+1)))
	}
	return &chroma.QueryResultImpl{
		IDLists:        []chroma.DocumentIDs{hits},
		DocumentsLists: []chroma.Documents{docs},
		MetadatasLists: []chroma.DocumentMetadatas{mds},
		DistancesLists: []embeddings.Distances{dists},
	}, nil
}

// fakeClient 客户端替身：绑定集合替身。
type fakeClient struct {
	chroma.Client

	coll *fakeCollection

	createdNames []string
	deletedNames []string
	getErr       error
	collExists   bool
}

func (f *fakeClient) Heartbeat(context.Context) error { return nil }

func (f *fakeClient) GetVersion(context.Context) (string, error) { return "1.0.0", nil }

func (f *fakeClient) GetCollection(_ context.Context, name string, _ ...chroma.GetCollectionOption) (chroma.Collection, error) {
	if f.getErr != nil {
		return nil, f.getErr
	}
	if !f.collExists {
		return nil, errFakeNotFound
	}
	return f.coll, nil
}

func (f *fakeClient) CreateCollection(_ context.Context, name string, _ ...chroma.CreateCollectionOption) (chroma.Collection, error) {
	f.createdNames = append(f.createdNames, name)
	f.collExists = true
	return f.coll, nil
}

func (f *fakeClient) DeleteCollection(_ context.Context, name string, _ ...chroma.DeleteCollectionOption) error {
	f.deletedNames = append(f.deletedNames, name)
	f.collExists = false
	return nil
}

var errFakeNotFound = &fakeNotFoundError{}

type fakeNotFoundError struct{}

func (e *fakeNotFoundError) Error() string { return "collection does not exist" }

// ---------- 组装助手 ----------

// newFakeRepo 构建绑定 fake 的仓库（集合名固定 coll，cosine 度量）。
func newFakeRepo[ENTITY any](t *testing.T) (*fakeClient, *fakeCollection, *Repository[ENTITY, ENTITY]) {
	t.Helper()
	fc := &fakeCollection{}
	svc := &fakeClient{coll: fc, collExists: true}
	c, err := NewClient(WithChromaClient(svc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	repo := NewRepository[ENTITY, ENTITY](c, "coll", vector.MetricCosine,
		mapper.NewCopierMapper[ENTITY, ENTITY](), log.GetLogger())
	return svc, fc, repo
}
