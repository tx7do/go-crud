package mixin

import (
	"reflect"
	"testing"
)

// TestIDMixinsInt64 验证 GORM 侧 64 位 ID mixin 统一为 int64，与 entgo 侧
// *64 mixin、viewer/audit 的 int64 契约一致（此前为 uint64）。
func TestIDMixinsInt64(t *testing.T) {
	int64Type := reflect.TypeOf(int64(0))
	ptrInt64Type := reflect.TypeOf((*int64)(nil))

	cases := []struct {
		name string
		val  any
		typ  reflect.Type
	}{
		{"AutoIncrementID64.ID", AutoIncrementID64{}.ID, int64Type},
		{"SnowflakeID.ID", SnowflakeID{}.ID, int64Type},
		{"TenantID64.TenantID", TenantID64{}.TenantID, ptrInt64Type},
		{"ParentID64.ParentID", ParentID64{}.ParentID, ptrInt64Type},
		{"CreateBy64.CreateBy", CreateBy64{}.CreateBy, ptrInt64Type},
		{"UpdateBy64.UpdateBy", UpdateBy64{}.UpdateBy, ptrInt64Type},
		{"DeleteBy64.DeleteBy", DeleteBy64{}.DeleteBy, ptrInt64Type},
		{"CreatedBy64.CreatedBy", CreatedBy64{}.CreatedBy, ptrInt64Type},
		{"UpdatedBy64.UpdatedBy", UpdatedBy64{}.UpdatedBy, ptrInt64Type},
		{"DeletedBy64.DeletedBy", DeletedBy64{}.DeletedBy, ptrInt64Type},
	}
	for _, tc := range cases {
		if got := reflect.TypeOf(tc.val); got != tc.typ {
			t.Errorf("%s type = %v, want %v", tc.name, got, tc.typ)
		}
	}
}

// TestSnowflakeIDBeforeCreateFillsInt64 验证 BeforeCreate 生成正 int64 ID。
func TestSnowflakeIDBeforeCreateFillsInt64(t *testing.T) {
	m := &SnowflakeID{}
	if err := m.BeforeCreate(nil); err != nil {
		t.Fatalf("BeforeCreate: %v", err)
	}
	if m.ID <= 0 {
		t.Fatalf("generated ID = %d, want positive int64", m.ID)
	}
}
