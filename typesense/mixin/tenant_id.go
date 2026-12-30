package mixin

import (
	"github.com/tx7do/go-crud/viewer"
)

// TenantID 多租户 mixin：实体嵌入本字段即声明为 tenant-scoped 文档
// （document 字段 tenant_id，json 序列化后即 Typesense 文档字段；
// 需在集合 schema 中将该字段声明为可过滤/facet 字段）。
type TenantID struct {
	TenantID int64 `json:"tenant_id,omitempty"`
}

// GetTenantID 实现 viewer.ScopedModel。
// 非正数视为无租户标识；正数原样返回（int64 无截断）。
func (m *TenantID) GetTenantID() *int64 {
	if m.TenantID <= 0 {
		return nil
	}
	v := m.TenantID
	return &v
}

// SetTenantID 实现 viewer.ScopedModel，供 Create 路径强制注入。
func (m *TenantID) SetTenantID(tid int64) {
	m.TenantID = tid
}

// 接口断言（编译期保证）。
var _ viewer.ScopedModel = (*TenantID)(nil)
