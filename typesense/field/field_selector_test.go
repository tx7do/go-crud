package field

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"google.golang.org/protobuf/types/known/fieldmaskpb"

	"github.com/tx7do/go-crud/typesense/query"
)

func TestBuildSelector(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()
	_, err := fs.BuildSelector(qb, []string{"id", "title", "createdAt"})
	require.NoError(t, err)
	req := qb.BuildSearch()
	require.NotNil(t, req.IncludeFields)
	assert.Equal(t, "id,title,created_at", *req.IncludeFields)
}

func TestBuildSelectorDottedPath(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()
	_, err := fs.BuildSelector(qb, []string{"rating.users"})
	require.NoError(t, err)
	req := qb.BuildSearch()
	require.NotNil(t, req.IncludeFields)
	assert.Equal(t, "rating.users", *req.IncludeFields)
}

func TestBuildSelectorDropsInvalid(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()
	// 含特殊字符的路径整条置空被跳过
	_, err := fs.BuildSelector(qb, []string{"title;drop", "id"})
	require.NoError(t, err)
	req := qb.BuildSearch()
	require.NotNil(t, req.IncludeFields)
	assert.Equal(t, "id", *req.IncludeFields)
}

func TestBuildSelectorEmpty(t *testing.T) {
	fs := NewFieldSelector()
	qb := query.NewQueryBuilder()

	_, err := fs.BuildSelector(qb, nil)
	require.NoError(t, err)
	assert.Nil(t, qb.BuildSearch().IncludeFields)

	_, err = fs.BuildSelector(qb, []string{"a b c"})
	require.NoError(t, err)
	assert.Nil(t, qb.BuildSearch().IncludeFields)
}

func TestNormalizePaths(t *testing.T) {
	got := NormalizePaths([]string{"id", "  title  ", "a.b", "bad;path", "*", "a.*"})
	assert.Equal(t, []string{"id", "title", "a.b", "", "*", "a.*"}, got)
}

func TestNormalizeFieldMaskPaths(t *testing.T) {
	fm := &fieldmaskpb.FieldMask{Paths: []string{"userName", "post.Title"}}
	NormalizeFieldMaskPaths(fm)
	assert.Equal(t, []string{"post.Title", "userName"}, fm.GetPaths())
}
