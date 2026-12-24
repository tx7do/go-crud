package mixin

import (
	"testing"

	"entgo.io/ent/schema/field"
)

// TestTenantIDFieldType 验证 TenantID 泛型按参数选择列类型：
// uint32→Uint32、int64→Int64、uint64→Uint64。
// c8d43ee 将 uint64 分支改为 int64 时丢失了 uint64 分支，
// TenantID[uint64] 曾静默回落到 Uint32。
func TestTenantIDFieldType(t *testing.T) {
	if got := (TenantID[uint32]{}).Fields()[0].Descriptor().Info.Type; got != field.TypeUint32 {
		t.Errorf("TenantID[uint32] field type = %v, want %v", got, field.TypeUint32)
	}
	if got := (TenantID[int64]{}).Fields()[0].Descriptor().Info.Type; got != field.TypeInt64 {
		t.Errorf("TenantID[int64] field type = %v, want %v", got, field.TypeInt64)
	}
	if got := (TenantID[uint64]{}).Fields()[0].Descriptor().Info.Type; got != field.TypeUint64 {
		t.Errorf("TenantID[uint64] field type = %v, want %v", got, field.TypeUint64)
	}
}
