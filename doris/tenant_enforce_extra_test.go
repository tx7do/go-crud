package doris

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-crud/viewer"
)

// tenant_enforce_extra_test.go：InjectTenantFilterIntoBaseWhere 各分支的
// 直接覆盖（Count/Exists/Get 原始 baseWhere 路径的租户注入）。

func TestInjectTenantFilterIntoBaseWhere(t *testing.T) {
	// 非 tenant 实体：原样透传
	w, a, err := InjectTenantFilterIntoBaseWhere[nonScopedEntity](context.Background(), "id = ?", []any{1})
	require.NoError(t, err)
	assert.Equal(t, "id = ?", w)
	assert.Equal(t, []any{1}, a)

	// tenant 实体 + 缺 viewer → fail-closed
	_, _, err = InjectTenantFilterIntoBaseWhere[scopedEntity](context.Background(), "id = ?", nil)
	assert.Error(t, err)

	// tenant 实体 + 平台视图 → 不注入
	ctxPlatform := viewer.WithContext(context.Background(), testEnforceViewer{tid: 0, platform: true})
	w, a, err = InjectTenantFilterIntoBaseWhere[scopedEntity](ctxPlatform, "id = ?", []any{1})
	require.NoError(t, err)
	assert.Equal(t, "id = ?", w)
	assert.Equal(t, []any{1}, a)

	ctxTenant := viewer.WithContext(context.Background(), testEnforceViewer{tid: 7})

	// 空 baseWhere → 直接生成 WHERE tenant_id = ?
	w, a, err = InjectTenantFilterIntoBaseWhere[scopedEntity](ctxTenant, "", nil)
	require.NoError(t, err)
	assert.Equal(t, "WHERE tenant_id = ?", w)
	assert.Equal(t, []any{int64(7)}, a)

	// 裸条件 → 补 WHERE 前缀再追加
	w, a, err = InjectTenantFilterIntoBaseWhere[scopedEntity](ctxTenant, "id = ?", []any{1})
	require.NoError(t, err)
	assert.Equal(t, "WHERE id = ? AND tenant_id = ?", w)
	assert.Equal(t, []any{1, int64(7)}, a)

	// 已带 WHERE 前缀 → 原样追加
	w, a, err = InjectTenantFilterIntoBaseWhere[scopedEntity](ctxTenant, "WHERE id = ?", []any{1})
	require.NoError(t, err)
	assert.Equal(t, "WHERE id = ? AND tenant_id = ?", w)
	assert.Equal(t, []any{1, int64(7)}, a)
}
