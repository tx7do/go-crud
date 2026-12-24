package mixin

import (
	"entgo.io/ent"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/mixin"

	"github.com/tx7do/go-crud/entgo/rule"
)

type TenantID[IDT uint32 | int64 | uint64] struct{ mixin.Schema }

// Fields 按泛型参数决定 tenant_id 列的宽度：uint32→field.Uint32，int64→field.Int64，uint64→field.Uint64。
func (TenantID[IDT]) Fields() []ent.Field {
	var zero IDT
	switch any(zero).(type) {
	case int64:
		return []ent.Field{
			field.Int64("tenant_id").
				Comment("租户ID").
				Immutable().
				Default(0).
				Nillable().
				Optional(),
		}
	case uint64:
		return []ent.Field{
			field.Uint64("tenant_id").
				Comment("租户ID").
				Immutable().
				Default(0).
				Nillable().
				Optional(),
		}
	default:
		return []ent.Field{
			field.Uint32("tenant_id").
				Comment("租户ID").
				Immutable().
				Default(0).
				Nillable().
				Optional(),
		}
	}
}

func (TenantID[IDT]) Policy() ent.Policy {
	return rule.TenantPrivacy[IDT]{}
}

//func (TenantID[IDT]) Interceptors() []ent.Interceptor {
//	return []ent.Interceptor{
//		interceptor.TenantInterceptor(),
//	}
//}
