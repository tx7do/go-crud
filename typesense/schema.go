package typesense

// 集合 schema 管理。
//
// Typesense 是 schema-first 引擎：建集合时必须声明字段（名称/类型/索引/
// 排序/facet 能力），过滤/排序/检索能力都是「schema 先行」——filter_by
// 要求字段 index:true（默认开），sort_by 要求 sort:true，facet 要求
// facet:true，全文检索要求字段出现在 query_by 可检索范围（index 字段默认可检索）。
//
// 语义对齐官方文档：https://typesense.org/docs/latest/api/collections.html

import (
	"context"
	stderrors "errors"
	"fmt"

	sdk "github.com/typesense/typesense-go/v4/typesense"

	api "github.com/typesense/typesense-go/v4/typesense/api"
)

// 字段类型常量（api.Field.Type 合法值，照录官方文档）。
const (
	FieldTypeString        = "string"
	FieldTypeInt32         = "int32"
	FieldTypeInt64         = "int64"
	FieldTypeFloat         = "float"
	FieldTypeBool          = "bool"
	FieldTypeStringArray   = "string[]"
	FieldTypeInt32Array    = "int32[]"
	FieldTypeInt64Array    = "int64[]"
	FieldTypeFloatArray    = "float[]"
	FieldTypeBoolArray     = "bool[]"
	FieldTypeAuto          = "auto"
	FieldTypeStringStar    = "string*"
	FieldTypeImage         = "image"
	FieldTypeGeoPoint      = "geopoint"
	FieldTypeObject        = "object"
	FieldTypeObjectArray   = "object[]"
	FieldTypeFloatGeoPoint = "geopoint[]"
)

// Field 集合字段声明（api.Field 的轻量构建器，指针开关由助手方法设置）。
type Field struct {
	api.Field
}

// NewField 创建必填字段（name/type 为 Typesense 必填项）。
func NewField(name string, fieldType string) *Field {
	return &Field{api.Field{Name: name, Type: fieldType}}
}

// Optional 标记字段可缺省。
func (f *Field) Optional() *Field {
	f.Field.Optional = boolPtr(true)
	return f
}

// Facet 标记字段可做 facet 分布。
func (f *Field) Facet() *Field {
	f.Field.Facet = boolPtr(true)
	return f
}

// Sortable 标记字段可排序（数值类型排序需此声明）。
func (f *Field) Sortable() *Field {
	f.Field.Sort = boolPtr(true)
	return f
}

// NoIndex 标记字段不建索引（不可过滤/检索，仅存储）。
func (f *Field) NoIndex() *Field {
	f.Field.Index = boolPtr(false)
	return f
}

// Infix 标记字段支持中缀匹配（符号/SKU 中段匹配）。
func (f *Field) Infix() *Field {
	f.Field.Infix = boolPtr(true)
	return f
}

// Locale 设置字段级语言（如 zh 中文分词）。
func (f *Field) Locale(locale string) *Field {
	f.Field.Locale = stringPtr(locale)
	return f
}

// CollectionSchema 集合 schema 声明。
type CollectionSchema struct {
	Name                string
	Fields              []*Field
	DefaultSortingField string // 数值排序缺省字段（可选）
	EnableNestedFields  bool   // 启用嵌套 object 字段（可选）
}

// BuildCollectionSchema 组装为 SDK schema。
func BuildCollectionSchema(s *CollectionSchema) (*api.CollectionSchema, error) {
	if s == nil || s.Name == "" {
		return nil, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if len(s.Fields) == 0 {
		return nil, fmt.Errorf("%w: collection fields are empty", ErrInvalidRequest)
	}

	out := &api.CollectionSchema{
		Name:   s.Name,
		Fields: make([]api.Field, 0, len(s.Fields)),
	}
	for _, f := range s.Fields {
		if f == nil || f.Field.Name == "" || f.Field.Type == "" {
			return nil, fmt.Errorf("%w: field name/type is empty", ErrInvalidRequest)
		}
		out.Fields = append(out.Fields, f.Field)
	}
	if s.DefaultSortingField != "" {
		out.DefaultSortingField = stringPtr(s.DefaultSortingField)
	}
	if s.EnableNestedFields {
		out.EnableNestedFields = boolPtr(true)
	}
	return out, nil
}

// TenantIDField 多租户字段声明（int64 + 可过滤；供租户隔离场景复用）。
func TenantIDField() *Field {
	f := NewField("tenant_id", FieldTypeInt64)
	return f.Facet()
}

// CreateCollection 创建集合（同步语义）。
// CreateCollection 创建集合（同步语义）。集合已存在时返回 ErrIndexAlreadyExists。
func (c *Client) CreateCollection(ctx context.Context, schema *CollectionSchema) error {
	if err := c.guardService(); err != nil {
		return err
	}
	apiSchema, err := BuildCollectionSchema(schema)
	if err != nil {
		return err
	}
	_, err = c.cli.Collections().Create(ctx, apiSchema)
	if err != nil {
		// 409（集合已存在）在集合语境下映射为 ErrIndexAlreadyExists
		var httpErr *sdk.HTTPError
		if stderrors.As(err, &httpErr) && httpErr.Status == 409 {
			return fmt.Errorf("%w: collection %q already exists", ErrIndexAlreadyExists, schema.GetName())
		}
		return wrapError(err, ErrCreateIndex, ErrIndexNotFound)
	}
	return nil
}

// HasCollection 判断集合是否存在。
func (c *Client) HasCollection(ctx context.Context, name string) (bool, error) {
	if err := c.guardService(); err != nil {
		return false, err
	}
	if name == "" {
		return false, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if _, err := c.cli.Collection(name).Retrieve(ctx); err != nil {
		if isNotFoundErr(err) {
			return false, nil
		}
		return false, wrapError(err, ErrRequestFailed, ErrIndexNotFound)
	}
	return true, nil
}

// EnsureCollection 集合不存在时创建（幂等）。
func (c *Client) EnsureCollection(ctx context.Context, schema *CollectionSchema) error {
	exists, err := c.HasCollection(ctx, schema.GetName())
	if err != nil {
		return err
	}
	if exists {
		return nil
	}
	return c.CreateCollection(ctx, schema)
}

// DeleteCollection 删除集合（不可恢复）。
// DeleteCollection 删除集合（不可恢复）。集合不存在视为删除成功（幂等）。
func (c *Client) DeleteCollection(ctx context.Context, name string) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if name == "" {
		return fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if _, err := c.cli.Collection(name).Delete(ctx); err != nil {
		if isNotFoundErr(err) {
			return nil
		}
		return wrapError(err, ErrDeleteIndex, ErrIndexNotFound)
	}
	return nil
}

// UpdateCollectionSchema 更新集合 schema（扩字段/改字段声明）。
func (c *Client) UpdateCollectionSchema(ctx context.Context, name string, fields []*Field) error {
	if err := c.guardService(); err != nil {
		return err
	}
	if name == "" {
		return fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	if len(fields) == 0 {
		return fmt.Errorf("%w: fields are empty", ErrInvalidRequest)
	}
	update := &api.CollectionUpdateSchema{Fields: make([]api.Field, 0, len(fields))}
	for _, f := range fields {
		if f == nil || f.Field.Name == "" || f.Field.Type == "" {
			return fmt.Errorf("%w: field name/type is empty", ErrInvalidRequest)
		}
		update.Fields = append(update.Fields, f.Field)
	}
	if _, err := c.cli.Collection(name).Update(ctx, update); err != nil {
		return wrapError(err, ErrUpdateDocument, ErrIndexNotFound)
	}
	return nil
}

// CollectionDocumentsCount 集合文档总数（集合元信息）。
func (c *Client) CollectionDocumentsCount(ctx context.Context, name string) (int64, error) {
	if err := c.guardService(); err != nil {
		return 0, err
	}
	if name == "" {
		return 0, fmt.Errorf("%w: collection name is empty", ErrInvalidRequest)
	}
	resp, err := c.cli.Collection(name).Retrieve(ctx)
	if err != nil {
		return 0, wrapError(err, ErrGetDocument, ErrIndexNotFound)
	}
	if resp.NumDocuments == nil {
		return 0, nil
	}
	return *resp.NumDocuments, nil
}

// getName 供 EnsureCollection 空指针安全读取集合名。
func (s *CollectionSchema) GetName() string {
	if s == nil {
		return ""
	}
	return s.Name
}

func stringPtr(s string) *string { return &s }

func boolPtr(b bool) *bool { return &b }
