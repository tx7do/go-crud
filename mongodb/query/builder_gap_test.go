package query

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	bsonV2 "go.mongodb.org/mongo-driver/v2/bson"
	optionsV2 "go.mongodb.org/mongo-driver/v2/mongo/options"
)

// 本文件覆盖零值 Builder（&Builder{}，findOpts/findOneOpts 为 nil）下各 Set 方法
// 的惰性初始化守卫分支，以及 BuildFind/BuildFindOne/Build 的空值兜底与
// lister 的 nil 接收者行为。

// TestSetMethods_OnZeroBuilder 零值 Builder 上调用各 Set 方法不应 panic。
func TestSetMethods_OnZeroBuilder(t *testing.T) {
	b := &Builder{}
	b.SetLimit(5)
	f, opts := b.Build()
	assert.Empty(t, f)
	require.NotNil(t, opts.Limit)
	assert.EqualValues(t, 5, *opts.Limit)

	b = &Builder{}
	b.SetSort(bsonV2.D{{Key: "a", Value: 1}})
	_, opts = b.Build()
	assert.NotNil(t, opts.Sort)

	b = &Builder{}
	b.SetSortWithPriority([]bsonV2.E{{Key: "b", Value: -1}})
	_, opts = b.Build()
	assert.NotNil(t, opts.Sort)

	b = &Builder{}
	b.SetProjection(bsonV2.M{"c": 1})
	_, opts = b.Build()
	assert.NotNil(t, opts.Projection)

	b = &Builder{}
	b.SetSkip(3)
	f, opts = b.Build()
	assert.Empty(t, f)
	require.NotNil(t, opts.Skip)
	assert.EqualValues(t, 3, *opts.Skip)

	b = &Builder{}
	b.SetSkipLimit(2, 7)
	_, opts = b.Build()
	require.NotNil(t, opts.Skip)
	require.NotNil(t, opts.Limit)
	assert.EqualValues(t, 2, *opts.Skip)
	assert.EqualValues(t, 7, *opts.Limit)
}

// TestSetPage_Guards SetPage 的越界参数归一化与惰性初始化。
func TestSetPage_Guards(t *testing.T) {
	// 零值 builder + page<1 + size<=0：归一化为 page=1, size=10
	b := &Builder{}
	b.SetPage(0, -1)
	_, opts := b.Build()
	require.NotNil(t, opts.Skip)
	require.NotNil(t, opts.Limit)
	assert.EqualValues(t, 0, *opts.Skip)
	assert.EqualValues(t, 10, *opts.Limit)

	// 正常值：offset=(page-1)*size
	b = &Builder{}
	b.SetPage(3, 20)
	_, opts = b.Build()
	assert.EqualValues(t, 40, *opts.Skip)
	assert.EqualValues(t, 20, *opts.Limit)
}

// TestBuildGuards_OnZeroBuilder Build/BuildFind/BuildFindOne 在零值 Builder 上的兜底。
func TestBuildGuards_OnZeroBuilder(t *testing.T) {
	// Build：findOpts 为 nil 时返回默认 FindOptions
	b := &Builder{filter: bsonV2.M{"a": 1}}
	f, opts := b.Build()
	assert.Equal(t, bsonV2.M{"a": 1}, f)
	require.NotNil(t, opts)

	// BuildFind：findOpts/filter 均为 nil
	fAny, lister, err := (&Builder{}).BuildFind()
	require.NoError(t, err)
	assert.Equal(t, bsonV2.M{}, fAny)
	require.NotNil(t, lister)

	// BuildFindOne：findOneOpts 为 nil + filter 为 nil
	fAny, oneLister, err := (&Builder{}).BuildFindOne()
	require.NoError(t, err)
	assert.Equal(t, bsonV2.M{}, fAny)
	require.NotNil(t, oneLister)
}

// TestBuildFindOne_SyncsSkip BuildFindOne 将 findOpts 的 Sort/Projection 同步进 findOneOpts，
// 并把 skip 应用到 findOneOpts。
func TestBuildFindOne_SyncsSkip(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSort(bsonV2.D{{Key: "created_at", Value: -1}})
	qb.SetProjection(bsonV2.M{"title": 1})
	qb.SetSkip(4)

	fAny, oneLister, err := qb.BuildFindOne()
	require.NoError(t, err)
	require.NotNil(t, fAny)

	applied := optionsV2.FindOneOptions{}
	for _, fn := range oneLister.List() {
		require.NoError(t, fn(&applied))
	}
	require.NotNil(t, applied.Skip)
	assert.EqualValues(t, 4, *applied.Skip)
	require.NotNil(t, applied.Sort)
	require.NotNil(t, applied.Projection)
	assert.Equal(t, bsonV2.M{"title": 1}, applied.Projection)
}

// TestListers_NilReceiversAndEmptyOpts lister 的 nil 接收者与空 opts 兜底。
func TestListers_NilReceiversAndEmptyOpts(t *testing.T) {
	var nilFind *findOptsLister
	assert.Nil(t, nilFind.List())

	var nilFindOne *findOneOptsLister
	assert.Nil(t, nilFindOne.List())

	// opts 非 nil 但各项为空：返回空列表（不 panic）
	assert.Empty(t, (&findOptsLister{opts: &optionsV2.FindOptions{}}).List())
	assert.Empty(t, (&findOneOptsLister{opts: &optionsV2.FindOneOptions{}}).List())
}

// TestFindLister_AppliesAll findOptsLister 将 skip/limit/sort/projection 全部应用。
func TestFindLister_AppliesAll(t *testing.T) {
	qb := NewQueryBuilder()
	qb.SetSkipLimit(1, 2)
	qb.SetSort(bsonV2.D{{Key: "x", Value: 1}})
	qb.SetProjection(bsonV2.M{"x": 1})

	_, lister, err := qb.BuildFind()
	require.NoError(t, err)

	applied := optionsV2.FindOptions{}
	for _, fn := range lister.List() {
		require.NoError(t, fn(&applied))
	}
	require.NotNil(t, applied.Skip)
	require.NotNil(t, applied.Limit)
	assert.EqualValues(t, 1, *applied.Skip)
	assert.EqualValues(t, 2, *applied.Limit)
	assert.NotNil(t, applied.Sort)
	assert.Equal(t, bsonV2.M{"x": 1}, applied.Projection)
}
