package mixin

import (
	"testing"

	"entgo.io/ent/dialect"
	"entgo.io/ent/schema/field"
)

// TestSnowflakeIdInt64 验证 SnowflakeId 主键为 int64，与外键/租户 ID 契约一致。
// 此前为 field.Uint64，与 *64 mixin、TenantID[int64]、viewer/audit 的 int64
// 类型不兼容（entc 对 edge 字段与主键类型不一致直接报错，runtime 默认值
// 断言的函数签名也必须为 func() int64）。
func TestSnowflakeIdInt64(t *testing.T) {
	fields := SnowflakeId{}.Fields()
	if len(fields) != 1 {
		t.Fatalf("expected 1 field, got %d", len(fields))
	}

	d := fields[0].Descriptor()
	if d.Err != nil {
		t.Fatalf("unexpected field descriptor error: %v", d.Err)
	}
	if d.Info.Type != field.TypeInt64 {
		t.Fatalf("id field type = %v, want %v", d.Info.Type, field.TypeInt64)
	}
	if got := d.SchemaType[dialect.MySQL]; got != "bigint" {
		t.Errorf("mysql schema type = %q, want %q", got, "bigint")
	}
	if got := d.SchemaType[dialect.Postgres]; got != "bigint" {
		t.Errorf("postgres schema type = %q, want %q", got, "bigint")
	}

	// 与 entc 生成的 runtime.go 保持同一断言：desc.Default.(func() int64)。
	fn, ok := d.Default.(func() int64)
	if !ok {
		t.Fatalf("default = %T, want func() int64", d.Default)
	}
	if id := fn(); id <= 0 {
		t.Fatalf("generated id = %d, want positive int64", id)
	}
}
