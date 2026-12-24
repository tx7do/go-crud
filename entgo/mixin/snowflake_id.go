package mixin

import (
	"entgo.io/ent"
	"entgo.io/ent/dialect"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/mixin"

	"github.com/tx7do/go-utils/id"
)

// 确保 SnowflakeId 实现了 ent.Mixin 接口
var _ ent.Mixin = (*SnowflakeId)(nil)

type SnowflakeId struct {
	mixin.Schema
}

// newSonyflakeID 生成 int64 主键：Sonyflake 为 63 位正整数（39 位时间戳 +
// 8 位机器 ID + 16 位序列号），落入 int64 不会溢出。
// 必须返回 int64：entc 生成的 runtime.go 以 desc.Default.(func() int64) 断言，
// 与 field.Int64 的类型必须严格一致，否则 init 阶段 panic。
func newSonyflakeID() int64 {
	return int64(id.GenerateSonyflakeID())
}

func (SnowflakeId) Fields() []ent.Field {
	return []ent.Field{
		field.Int64("id").
			Comment("id").
			DefaultFunc(newSonyflakeID).
			Positive().
			Immutable().
			SchemaType(map[string]string{
				dialect.MySQL:    "bigint",
				dialect.Postgres: "bigint",
			}),
	}
}
