package field

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	bsonV2 "go.mongodb.org/mongo-driver/v2/bson"

	"github.com/tx7do/go-crud/mongodb/query"
)

// 本文件补充 Selector.BuildSelector 的守卫分支与键构造分支。

// TestBuildSelector_NilBuilder builder 为 nil 时返回 nil, nil（不 panic）。
func TestBuildSelector_NilBuilder(t *testing.T) {
	fs := NewFieldSelector()
	qb, err := fs.BuildSelector(nil, []string{"id"})
	assert.Nil(t, qb)
	assert.NoError(t, err)
}

// TestBuildSelector_EmptyFields 空 fields 时不设置投影。
func TestBuildSelector_EmptyFields(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()

	got, err := fs.BuildSelector(qb, nil)
	assert.NoError(t, err)
	assert.Same(t, qb, got)

	got, err = fs.BuildSelector(qb, []string{})
	assert.NoError(t, err)
	assert.Same(t, qb, got)

	_, opts := got.Build()
	assert.Nil(t, opts.Projection)
}

// TestBuildSelector_InvalidFieldsDropped 全部非法字段：不设置投影。
func TestBuildSelector_InvalidFieldsDropped(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()

	// 规范化后为空
	got, err := fs.BuildSelector(qb, []string{"", "  "})
	assert.NoError(t, err)
	assert.Same(t, qb, got)

	// 字段名含非法字符（不满足 fieldNameRegexp）
	got, err = fs.BuildSelector(qb, []string{"hello world", "a;b"})
	assert.NoError(t, err)
	assert.Same(t, qb, got)

	_, opts := got.Build()
	assert.Nil(t, opts.Projection)
}

// TestBuildSelector_DotPathAndSnakeCase 点路径与 snake_case 键构造。
func TestBuildSelector_DotPathAndSnakeCase(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()

	_, err := fs.BuildSelector(qb, []string{"userName", "user.profile.tags"})
	require.NoError(t, err)

	_, opts := qb.Build()
	require.NotNil(t, opts.Projection)
	assert.Equal(t,
		bsonV2.M{"user_name": int32(1), "user.profile.tags": int32(1)},
		opts.Projection,
	)
}

// TestBuildSelector_MixedValidAndInvalid 混合合法/非法字段：仅保留合法项。
func TestBuildSelector_MixedValidAndInvalid(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()

	_, err := fs.BuildSelector(qb, []string{"id", "bad field!", ""})
	require.NoError(t, err)

	_, opts := qb.Build()
	assert.Equal(t, bsonV2.M{"id": int32(1)}, opts.Projection)
}
