package mongodb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tx7do/go-crud/mongodb/mixin"
	"github.com/tx7do/go-crud/mongodb/query"
	"github.com/tx7do/go-utils/mapper"
	"github.com/tx7do/go-utils/trans"
	"github.com/tx7do/go-wind/log"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	bsonV2 "go.mongodb.org/mongo-driver/v2/bson"
	mongoV2 "go.mongodb.org/mongo-driver/v2/mongo"

	paginationV1 "github.com/tx7do/go-crud/api/gen/go/pagination/v1"
	"github.com/tx7do/go-crud/viewer"
)

// 本文件为离线单元测试：以 cli 为 nil 的 &Client{} 充当「已注入但未初始化」的客户端，
// 只能走到 client 包装方法的守卫分支（ErrClientDisconnected），
// 借此覆盖 repository 各方法在真正触网之前的全部可离线路径（过滤/投影/排序/租户注入等）。

// scopedRepoEntity 嵌入 TenantID mixin，实现 viewer.ScopedModel（供租户分支测试）。
type scopedRepoEntity struct {
	mixin.TenantID
	Name string `bson:"name"`
}

// plainRepoEntity 非租户实体。
type plainRepoEntity struct {
	ID   int    `bson:"id"`
	Name string `bson:"name"`
}

// TestNewRepository_FullInit 构造器应初始化全部子组件。
func TestNewRepository_FullInit(t *testing.T) {
	repo := NewRepository[plainRepoEntity, plainRepoEntity](
		&Client{}, "coll", mapper.NewCopierMapper[plainRepoEntity, plainRepoEntity](), log.GetLogger(),
	)
	require.NotNil(t, repo)
	assert.NotNil(t, repo.mapper)
	assert.NotNil(t, repo.structuredFilter)
	assert.NotNil(t, repo.structuredSorting)
	assert.NotNil(t, repo.orderByStringConverter)
	assert.NotNil(t, repo.fieldSelector)
	assert.NotNil(t, repo.offsetPaginator)
	assert.NotNil(t, repo.pagePaginator)
	assert.NotNil(t, repo.tokenPaginator)
	assert.Equal(t, "coll", repo.collection)
}

// TestRepository_Guards_EmptyCollection client 非 nil 但 collection 为空 → 各方法报错。
func TestRepository_Guards_EmptyCollection(t *testing.T) {
	ctx := context.Background()
	m := mapper.NewCopierMapper[plainRepoEntity, plainRepoEntity]()
	repo := NewRepository[plainRepoEntity, plainRepoEntity](&Client{}, "", m, nil)

	_, _, err := repo.ListWithPaging(ctx, &paginationV1.PagingRequest{})
	assert.EqualError(t, err, "collection is empty")

	_, _, err = repo.ListWithPagination(ctx, &paginationV1.PaginationRequest{})
	assert.EqualError(t, err, "collection is empty")

	_, err = repo.Get(ctx, nil, nil)
	assert.EqualError(t, err, "collection is empty")

	_, err = repo.Create(ctx, &plainRepoEntity{})
	assert.EqualError(t, err, "collection is empty")

	_, err = repo.BatchCreate(ctx, []*plainRepoEntity{{}})
	assert.EqualError(t, err, "collection is empty")

	_, err = repo.Update(ctx, query.NewQueryBuilder(), bsonV2.M{})
	assert.EqualError(t, err, "collection is empty")

	_, err = repo.Delete(ctx, query.NewQueryBuilder())
	assert.EqualError(t, err, "collection is empty")

	_, err = repo.Count(ctx, nil)
	assert.EqualError(t, err, "collection is empty")

	_, err = repo.Exists(ctx, nil)
	assert.EqualError(t, err, "collection is empty")
}

// TestRepository_Get_OfflineDeep 未初始化客户端：Get 走完租户注入/FindOne 构建后，
// 在 client.FindOne 守卫处返回 ErrClientDisconnected。
func TestRepository_Get_OfflineDeep(t *testing.T) {
	ctx := context.Background()
	m := mapper.NewCopierMapper[plainRepoEntity, plainRepoEntity]()
	repo := NewRepository[plainRepoEntity, plainRepoEntity](&Client{}, "items", m, nil)

	// qb 为 nil 时自动新建；viewMask 为 nil
	_, err := repo.Get(ctx, nil, nil)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)

	// 带 viewMask：fieldSelector 分支后同样在 FindOne 处失败
	vm := &fieldmaskpb.FieldMask{Paths: []string{"id", "name"}}
	_, err = repo.Get(ctx, query.NewQueryBuilder().Where(bsonV2.M{"id": 1}), vm)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
}

// TestRepository_Create_OfflineDeep Create 的租户强制与 InsertOne 守卫分支。
func TestRepository_Create_OfflineDeep(t *testing.T) {
	m := mapper.NewCopierMapper[plainRepoEntity, plainRepoEntity]()
	repo := NewRepository[plainRepoEntity, plainRepoEntity](&Client{}, "items", m, nil)

	// 非 tenant 实体：租户强制直通，随后 InsertOne 守卫失败
	_, err := repo.Create(context.Background(), &plainRepoEntity{ID: 1})
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)

	// tenant 实体 + 缺身份：fail-closed（不触网即报错）
	mS := mapper.NewCopierMapper[scopedRepoEntity, scopedRepoEntity]()
	repoS := NewRepository[scopedRepoEntity, scopedRepoEntity](&Client{}, "items", mS, nil)
	_, err = repoS.Create(context.Background(), &scopedRepoEntity{Name: "x"})
	assert.Error(t, err)

	// tenant 实体 + 租户视图：强制覆盖 tenant_id 后在 InsertOne 守卫失败
	ctx := viewer.WithContext(context.Background(), testEnforceViewer{tid: 7})
	out, err := repoS.Create(ctx, &scopedRepoEntity{Name: "y"})
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
	assert.Nil(t, out)
}

// TestRepository_BatchCreate_OfflineDeep 批量插入跳过 nil 元素后在 InsertMany 守卫失败。
func TestRepository_BatchCreate_OfflineDeep(t *testing.T) {
	m := mapper.NewCopierMapper[plainRepoEntity, plainRepoEntity]()
	repo := NewRepository[plainRepoEntity, plainRepoEntity](&Client{}, "items", m, nil)

	_, err := repo.BatchCreate(context.Background(), []*plainRepoEntity{{ID: 1}, nil, {ID: 2}})
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
}

// TestRepository_Update_Delete_OfflineDeep Update/Delete 的租户注入与守卫分支。
func TestRepository_Update_Delete_OfflineDeep(t *testing.T) {
	ctx := context.Background()
	m := mapper.NewCopierMapper[plainRepoEntity, plainRepoEntity]()
	repo := NewRepository[plainRepoEntity, plainRepoEntity](&Client{}, "items", m, nil)

	qb := query.NewQueryBuilder().Where(bsonV2.M{"id": 1})

	_, err := repo.Update(ctx, qb, bsonV2.M{"$set": bsonV2.M{"name": "n"}})
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)

	_, err = repo.Delete(ctx, qb)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)

	// 租户实体 + 缺身份：fail-closed，先于网络层报错
	mS := mapper.NewCopierMapper[scopedRepoEntity, scopedRepoEntity]()
	repoS := NewRepository[scopedRepoEntity, scopedRepoEntity](&Client{}, "items", mS, nil)
	_, err = repoS.Update(context.Background(), qb, bsonV2.M{"$set": bsonV2.M{"name": "n"}})
	assert.Error(t, err)
	_, err = repoS.Delete(context.Background(), qb)
	assert.Error(t, err)
}

// TestRepository_Count_Exists_OfflineDeep Count/Exists 在客户端守卫处失败。
func TestRepository_Count_Exists_OfflineDeep(t *testing.T) {
	ctx := context.Background()
	m := mapper.NewCopierMapper[plainRepoEntity, plainRepoEntity]()
	repo := NewRepository[plainRepoEntity, plainRepoEntity](&Client{}, "items", m, nil)

	n, err := repo.Count(ctx, nil) // qb 为 nil 自动新建
	assert.Zero(t, n)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)

	n, err = repo.Count(ctx, query.NewQueryBuilder().Where(bsonV2.M{"id": 1}))
	assert.Zero(t, n)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)

	ok, err := repo.Exists(ctx, nil)
	assert.False(t, ok)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
}

// TestRepository_ListWithPaging_OfflineDeep 覆盖过滤转换/投影/排序/租户注入等前置逻辑，
// 最终在 Count 的客户端守卫处失败。
func TestRepository_ListWithPaging_OfflineDeep(t *testing.T) {
	m := mapper.NewCopierMapper[plainRepoEntity, plainRepoEntity]()
	repo := NewRepository[plainRepoEntity, plainRepoEntity](&Client{}, "items", m, nil)

	// Query + FieldMask + OrderBy(JSON) 全链路
	req := &paginationV1.PagingRequest{
		FilteringType: &paginationV1.PagingRequest_Query{Query: `{"id": 1}`},
		FieldMask:     &fieldmaskpb.FieldMask{Paths: []string{"id"}},
		OrderBy:       trans.Ptr(`["created_at"]`),
	}
	_, _, err := repo.ListWithPaging(context.Background(), req)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)

	// Sorting 结构化排序分支（无 OrderBy）
	req2 := &paginationV1.PagingRequest{
		FilteringType: &paginationV1.PagingRequest_FilterExpr{
			FilterExpr: &paginationV1.FilterExpr{
				Type: paginationV1.ExprType_AND,
				Conditions: []*paginationV1.FilterCondition{{
					Field:      "status",
					Op:         paginationV1.Operator_EQ,
					ValueOneof: &paginationV1.FilterCondition_Value{Value: "open"},
				}},
			},
		},
		Sorting: []*paginationV1.Sorting{{Field: "created_at", Direction: paginationV1.Sorting_DESC}},
	}
	_, _, err = repo.ListWithPaging(context.Background(), req2)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)

	// Query 非法 JSON：转换器直接报错（不触网）
	req3 := &paginationV1.PagingRequest{
		FilteringType: &paginationV1.PagingRequest_Query{Query: `{"bad`},
	}
	_, _, err = repo.ListWithPaging(context.Background(), req3)
	assert.Error(t, err)

	// OrderBy 非法：排序串解析报错
	req4 := &paginationV1.PagingRequest{OrderBy: trans.Ptr(`[123,]`)}
	_, _, err = repo.ListWithPaging(context.Background(), req4)
	assert.Error(t, err)

	// 租户实体 + 缺身份：租户强制 fail-closed（先于 Count 触发）
	mS := mapper.NewCopierMapper[scopedRepoEntity, scopedRepoEntity]()
	repoS := NewRepository[scopedRepoEntity, scopedRepoEntity](&Client{}, "items", mS, nil)
	_, _, err = repoS.ListWithPaging(context.Background(), &paginationV1.PagingRequest{})
	assert.Error(t, err)
}

// TestRepository_ListWithPagination_OfflineDeep 同上，针对 PaginationRequest。
func TestRepository_ListWithPagination_OfflineDeep(t *testing.T) {
	m := mapper.NewCopierMapper[plainRepoEntity, plainRepoEntity]()
	repo := NewRepository[plainRepoEntity, plainRepoEntity](&Client{}, "items", m, nil)

	req := &paginationV1.PaginationRequest{
		FilteringType: &paginationV1.PaginationRequest_FilterExpr{
			FilterExpr: &paginationV1.FilterExpr{
				Type: paginationV1.ExprType_OR,
				Conditions: []*paginationV1.FilterCondition{{
					Field:      "status",
					Op:         paginationV1.Operator_EQ,
					ValueOneof: &paginationV1.FilterCondition_Value{Value: "open"},
				}},
			},
		},
		FieldMask: &fieldmaskpb.FieldMask{Paths: []string{"id"}},
		OrderBy:   trans.Ptr(`["-created_at"]`),
	}
	_, _, err := repo.ListWithPagination(context.Background(), req)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
}

// TestInjectTenantFilter_NilBuilder qb 为 nil 时直接放行。
func TestInjectTenantFilter_NilBuilder(t *testing.T) {
	assert.NoError(t, InjectTenantFilterIntoBuilder[scopedRepoEntity](context.Background(), nil))
}

// TestRepository_TenantScopedListWithTenantContext 租户视图下列表走完租户注入，
// 在 Count 守卫处失败（验证注入不 panic、不放行他租户）。
func TestRepository_TenantScopedListWithTenantContext(t *testing.T) {
	ctx := viewer.WithContext(context.Background(), testEnforceViewer{tid: 9})
	mS := mapper.NewCopierMapper[scopedRepoEntity, scopedRepoEntity]()
	repoS := NewRepository[scopedRepoEntity, scopedRepoEntity](&Client{}, "items", mS, nil)

	_, _, err := repoS.ListWithPaging(ctx, &paginationV1.PagingRequest{})
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
}
