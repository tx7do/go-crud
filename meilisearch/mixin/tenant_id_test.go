package mixin

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-crud/viewer"
)

func TestScopedModelImplementation(t *testing.T) {
	// 编译期断言之外的行为断言：正数原样返回，非正数视为无租户标识
	m := &TenantID{TenantID: 7}
	tid := m.GetTenantID()
	require.NotNil(t, tid)
	assert.Equal(t, int64(7), *tid)

	m = &TenantID{TenantID: 0}
	assert.Nil(t, m.GetTenantID())

	m = &TenantID{TenantID: -1}
	assert.Nil(t, m.GetTenantID())
}

func TestSetTenantID(t *testing.T) {
	m := &TenantID{}
	m.SetTenantID(42)
	assert.Equal(t, int64(42), m.TenantID)
}

func TestImplementsScopedModel(t *testing.T) {
	// 反射检查与 viewer.IsTenantScopedType 一致：指针类型实现 ScopedModel
	assert.True(t, viewer.IsTenantScopedType[TenantID]())
}

func TestJSONTag(t *testing.T) {
	// 序列化字段名固定为 tenant_id（即 Meilisearch 文档字段名）
	m := &TenantID{TenantID: 7}
	raw, err := json.Marshal(m)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"tenant_id":7`)
}
