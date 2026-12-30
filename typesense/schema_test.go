package typesense

// schema.go 的离线测试：字段构建器与集合生命周期管理（fake）。

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/typesense/typesense-go/v4/typesense/api"
)

func TestFieldBuilders(t *testing.T) {
	f := NewField("id", FieldTypeInt64).
		Optional().
		Facet().
		Sortable().
		NoIndex().
		Infix().
		Locale("zh")

	assert.Equal(t, "id", f.Field.Name)
	assert.Equal(t, FieldTypeInt64, f.Field.Type)
	require.NotNil(t, f.Field.Optional)
	assert.True(t, *f.Field.Optional)
	require.NotNil(t, f.Field.Facet)
	assert.True(t, *f.Field.Facet)
	require.NotNil(t, f.Field.Sort)
	assert.True(t, *f.Field.Sort)
	require.NotNil(t, f.Field.Index)
	assert.False(t, *f.Field.Index)
	require.NotNil(t, f.Field.Infix)
	assert.True(t, *f.Field.Infix)
	require.NotNil(t, f.Field.Locale)
	assert.Equal(t, "zh", *f.Field.Locale)
}

func TestTenantIDField(t *testing.T) {
	f := TenantIDField()
	assert.Equal(t, "tenant_id", f.Field.Name)
	assert.Equal(t, FieldTypeInt64, f.Field.Type)
	require.NotNil(t, f.Field.Facet)
	assert.True(t, *f.Field.Facet)
}

func TestBuildCollectionSchema(t *testing.T) {
	// 合法 schema
	schema, err := BuildCollectionSchema(&CollectionSchema{
		Name:                "articles",
		Fields:              []*Field{NewField("id", FieldTypeInt64), nil},
		DefaultSortingField: "id",
		EnableNestedFields:  true,
	})
	// nil 字段被拒绝（fail-closed）
	assert.ErrorIs(t, err, ErrInvalidRequest)
	assert.Nil(t, schema)

	schema, err = BuildCollectionSchema(&CollectionSchema{
		Name:                "articles",
		Fields:              []*Field{NewField("id", FieldTypeInt64), NewField("title", FieldTypeString)},
		DefaultSortingField: "id",
		EnableNestedFields:  true,
	})
	require.NoError(t, err)
	require.NotNil(t, schema)
	assert.Equal(t, "articles", schema.Name)
	assert.Len(t, schema.Fields, 2)
	require.NotNil(t, schema.DefaultSortingField)
	assert.Equal(t, "id", *schema.DefaultSortingField)
	require.NotNil(t, schema.EnableNestedFields)
	assert.True(t, *schema.EnableNestedFields)

	// 无集合名
	_, err = BuildCollectionSchema(&CollectionSchema{Fields: []*Field{NewField("id", FieldTypeInt64)}})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// 空字段列表
	_, err = BuildCollectionSchema(&CollectionSchema{Name: "x"})
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// nil schema
	_, err = BuildCollectionSchema(nil)
	assert.ErrorIs(t, err, ErrInvalidRequest)

	// 字段缺类型
	_, err = BuildCollectionSchema(&CollectionSchema{
		Name:   "x",
		Fields: []*Field{{api.Field{Name: "id", Type: ""}}},
	})
	assert.ErrorIs(t, err, ErrInvalidRequest)
}

func TestClient_SchemaManagement(t *testing.T) {
	fc := &fakeAPIClient{}
	c, err := NewClient(WithAPIClient(fc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	ctx := context.Background()

	schema := &CollectionSchema{
		Name:   "articles",
		Fields: []*Field{NewField("id", FieldTypeInt64)},
	}

	// 不存在 → 创建
	require.NoError(t, c.EnsureCollection(ctx, schema))
	require.Len(t, fc.createdSchema, 1)
	assert.Equal(t, "articles", fc.createdSchema[0].Name)
	assert.True(t, fc.collExists)

	// 已存在 → 不重复创建
	require.NoError(t, c.EnsureCollection(ctx, schema))
	assert.Len(t, fc.createdSchema, 1)

	exists, err := c.HasCollection(ctx, "articles")
	require.NoError(t, err)
	assert.True(t, exists)

	// schema 扩展
	require.NoError(t, c.UpdateCollectionSchema(ctx, "articles", []*Field{
		NewField("status", FieldTypeString).Optional(),
	}))

	// 文档计数
	fc.docs = docsOf(t, []tEntity{{ID: 1}, {ID: 2}})
	count, err := c.CollectionDocumentsCount(ctx, "articles")
	require.NoError(t, err)
	assert.Equal(t, int64(2), count)

	// 删除
	require.NoError(t, c.DeleteCollection(ctx, "articles"))
	assert.Equal(t, []string{"articles"}, fc.deletedColls)
	assert.False(t, fc.collExists)

	exists, err = c.HasCollection(ctx, "articles")
	require.NoError(t, err)
	assert.False(t, exists)
}

func TestClient_SchemaGuards(t *testing.T) {
	fc := &fakeAPIClient{}
	c, err := NewClient(WithAPIClient(fc))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	ctx := context.Background()

	assert.ErrorIs(t, c.EnsureCollection(ctx, nil), ErrInvalidRequest)
	assert.ErrorIs(t, c.CreateCollection(ctx, nil), ErrInvalidRequest)
	assert.ErrorIs(t, c.UpdateCollectionSchema(ctx, "", nil), ErrInvalidRequest)
	assert.ErrorIs(t, c.UpdateCollectionSchema(ctx, "coll", []*Field{nil}), ErrInvalidRequest)
	assert.ErrorIs(t, c.DeleteCollection(ctx, ""), ErrInvalidRequest)
	_, err = c.CollectionDocumentsCount(ctx, "")
	assert.ErrorIs(t, err, ErrInvalidRequest)
}
