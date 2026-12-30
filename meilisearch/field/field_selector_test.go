package field

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/tx7do/go-crud/meilisearch/query"
)

func TestBuildSelector(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()
	_, err := fs.BuildSelector(qb, []string{"id", "title", "createdAt"})
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "title", "created_at"}, qb.BuildSearch().AttributesToRetrieve)
}

func TestBuildSelectorDottedPath(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()
	_, err := fs.BuildSelector(qb, []string{"rating.users"})
	require.NoError(t, err)
	assert.Equal(t, []string{"rating.users"}, qb.BuildSearch().AttributesToRetrieve)
}

func TestBuildSelectorDropsInvalid(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()
	// 含特殊字符的路径整条置空被跳过
	_, err := fs.BuildSelector(qb, []string{"title;drop", "id"})
	require.NoError(t, err)
	assert.Equal(t, []string{"id"}, qb.BuildSearch().AttributesToRetrieve)
}

func TestBuildSelectorEmpty(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()

	// 空 fields → 原样返回
	_, err := fs.BuildSelector(qb, nil)
	require.NoError(t, err)
	assert.Empty(t, qb.BuildSearch().AttributesToRetrieve)

	// 全部无效 → 不设置投影（全字段返回）
	_, err = fs.BuildSelector(qb, []string{"a b c"})
	require.NoError(t, err)
	assert.Empty(t, qb.BuildSearch().AttributesToRetrieve)
}

func TestNormalizePaths(t *testing.T) {
	got := NormalizePaths([]string{"id", "  title  ", "a.b", "bad;path", "*", "a.*"})
	assert.Equal(t, []string{"id", "title", "a.b", "", "*", "a.*"}, got)
}

func TestNormalizeFieldMaskPaths(t *testing.T) {
	// FieldMask.Normalize 仅排序路径（proto3 规范），段落合法性由 NormalizePaths 校验
	fm := &fieldmaskpb.FieldMask{Paths: []string{"userName", "post.Title"}}
	NormalizeFieldMaskPaths(fm)
	assert.Equal(t, []string{"post.Title", "userName"}, fm.GetPaths())

	// 非法段路径被置空
	fm = &fieldmaskpb.FieldMask{Paths: []string{"bad;path", "ok_path"}}
	NormalizeFieldMaskPaths(fm)
	assert.Equal(t, []string{"", "ok_path"}, fm.GetPaths())
}
