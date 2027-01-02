package mongodb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/tx7do/go-utils/mapper"

	bsonV2 "go.mongodb.org/mongo-driver/v2/bson"
	mongoV2 "go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/tx7do/go-crud/mongodb/mixin"
	"github.com/tx7do/go-crud/mongodb/query"
	"github.com/tx7do/go-crud/vector"
)

// 本文件为离线单元测试：SearchByVector 走完租户注入 / pre-filter 构建 / 管道构造后，
// 在 client.Aggregate 守卫处失败（cli 为 nil，不触网）。

// TestSearchByVector_PipelineBuilt_AggregateGuard 合法查询：管道构造成功，
// 执行阶段在 Aggregate 守卫处返回 ErrClientDisconnected。
func TestSearchByVector_PipelineBuilt_AggregateGuard(t *testing.T) {
	ctx := context.Background()
	repo := NewRepository[testVectorDoc, testVectorDoc](
		&Client{}, "docs", mapper.NewCopierMapper[testVectorDoc, testVectorDoc](), nil,
	)

	// qb 带 pre-filter：覆盖 filterDoc 提取路径
	qb := query.NewQueryBuilder().Where(bsonV2.M{"category": "news"})
	q := &vector.Query{
		Index:  "doc_vector_index",
		Field:  "embedded",
		Vector: []float32{0.1, 0.2},
		TopK:   5,
	}
	res, err := repo.SearchByVector(ctx, qb, q)
	assert.Nil(t, res)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)

	// qb 为 nil：filterDoc 为空，同样在 Aggregate 守卫处失败
	res, err = repo.SearchByVector(ctx, nil, q)
	assert.Nil(t, res)
	assert.ErrorIs(t, err, mongoV2.ErrClientDisconnected)
}

// TestSearchByVector_QueryInvalid 管道构造失败应原样透传，不触网。
func TestSearchByVector_QueryInvalid(t *testing.T) {
	ctx := context.Background()
	repo := NewRepository[testVectorDoc, testVectorDoc](
		&Client{}, "docs", mapper.NewCopierMapper[testVectorDoc, testVectorDoc](), nil,
	)

	// TopK 非法（vector.Query.Validate 失败）
	res, err := repo.SearchByVector(ctx, query.NewQueryBuilder(), &vector.Query{
		Index: "idx", Field: "embedded", Vector: []float32{1}, TopK: 0,
	})
	assert.Nil(t, res)
	assert.Error(t, err)
}

// TestSearchByVector_TenantScopedFailClosed 租户实体缺身份 fail-closed，
// 在租户注入处即报错（先于管道构造）。
func TestSearchByVector_TenantScopedFailClosed(t *testing.T) {
	type scopedDoc struct {
		mixin.TenantID
		Content string `bson:"content"`
	}
	repo := NewRepository[scopedDoc, scopedDoc](
		&Client{}, "docs", mapper.NewCopierMapper[scopedDoc, scopedDoc](), nil,
	)
	_, err := repo.SearchByVector(context.Background(), query.NewQueryBuilder(), &vector.Query{
		Index: "idx", Field: "embedded", Vector: []float32{1}, TopK: 1,
	})
	assert.Error(t, err)
}
