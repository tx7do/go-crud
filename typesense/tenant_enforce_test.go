package typesense

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/tx7do/go-crud/typesense/query"
	"github.com/tx7do/go-crud/viewer"
)

func TestInjectTenantFilterIntoBuilder_Scoped(t *testing.T) {
	// 租户业务视图：注入 tenant_id:=7（与已有条件 && 合并）
	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "open")
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](tcCtx7, qb))
	assert.Equal(t, "status:=open && tenant_id:=7", qb.BuildFilter())

	// 空条件：仅租户谓词
	qb = query.NewQueryBuilder()
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](tcCtx7, qb))
	assert.Equal(t, "tenant_id:=7", qb.BuildFilter())
}

func TestInjectTenantFilterIntoBuilder_PlatformPass(t *testing.T) {
	// 平台视图：不注入
	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "open")
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](tcCtxPlatform, qb))
	assert.Equal(t, "status:=open", qb.BuildFilter())

	// 系统视图：不注入
	sysCtx := viewer.WithContext(context.Background(), testEnforceViewer{tid: 0, system: true})
	qb = query.NewQueryBuilder()
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](sysCtx, qb))
	assert.Equal(t, "", qb.BuildFilter())
}

func TestInjectTenantFilterIntoBuilder_FailClosed(t *testing.T) {
	qb := query.NewQueryBuilder()
	err := InjectTenantFilterIntoBuilder[tEntity](context.Background(), qb)
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

func TestInjectTenantFilterIntoBuilder_NonScopedSkip(t *testing.T) {
	qb := query.NewQueryBuilder()
	require.NoError(t, InjectTenantFilterIntoBuilder[tPlainEntity](context.Background(), qb))
	assert.Equal(t, "", qb.BuildFilter())

	qb = query.NewQueryBuilder()
	qb.SetEqual("status", "open")
	require.NoError(t, InjectTenantFilterIntoBuilder[tPlainEntity](tcCtx7, qb))
	assert.Equal(t, "status:=open", qb.BuildFilter())
}

func TestInjectTenantFilterIntoBuilder_NilBuilder(t *testing.T) {
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](tcCtx7, nil))
}

func TestVerifyTenantOnHit(t *testing.T) {
	hit := func(tid float64) map[string]any {
		return map[string]any{"tenant_id": tid, "id": float64(1)}
	}

	// 租户一致 → 放行
	assert.NoError(t, verifyTenantOnHit[tEntity](tcCtx7, hit(7)))

	// 租户不一致 → errTenantMismatch（列表路径上抛）
	err := verifyTenantOnHit[tEntity](tcCtx7, hit(9))
	assert.ErrorIs(t, err, errTenantMismatch)

	// 无 tenant_id 字段 / 负值 → 视为无租户标识 → mismatch
	assert.ErrorIs(t, verifyTenantOnHit[tEntity](tcCtx7, map[string]any{"id": float64(1)}), errTenantMismatch)
	assert.ErrorIs(t, verifyTenantOnHit[tEntity](tcCtx7, hit(-3)), errTenantMismatch)
	// 类型不符 → mismatch
	assert.ErrorIs(t, verifyTenantOnHit[tEntity](tcCtx7, map[string]any{"tenant_id": "7"}), errTenantMismatch)

	// 平台视图 → 放行
	assert.NoError(t, verifyTenantOnHit[tEntity](tcCtxPlatform, hit(9)))

	// 缺 ViewerContext → fail-closed
	assert.ErrorIs(t, verifyTenantOnHit[tEntity](context.Background(), hit(7)), viewer.ErrMissingViewer)

	// 非 scoped 实体 → 放行
	assert.NoError(t, verifyTenantOnHit[tPlainEntity](context.Background(), hit(9)))
}

func TestVerifyTenantOnInstance(t *testing.T) {
	ent := &tEntity{ID: 1, Title: "a"}
	ent.SetTenantID(7)
	assert.NoError(t, verifyTenantOnInstance[tEntity](tcCtx7, ent))

	ent.SetTenantID(9)
	assert.ErrorIs(t, verifyTenantOnInstance[tEntity](tcCtx7, ent), errTenantMismatch)

	assert.NoError(t, verifyTenantOnInstance[tEntity](tcCtxPlatform, ent))
	assert.ErrorIs(t, verifyTenantOnInstance[tEntity](context.Background(), ent), viewer.ErrMissingViewer)

	plain := &tPlainEntity{ID: 1}
	assert.NoError(t, verifyTenantOnInstance[tPlainEntity](tcCtx7, plain))
}

func TestFoldTenantMismatch(t *testing.T) {
	assert.NoError(t, foldTenantMismatch(nil))
	plain := assert.AnError
	assert.Same(t, plain, foldTenantMismatch(plain))
	assert.ErrorIs(t, foldTenantMismatch(errTenantMismatch), ErrDocumentNotFound)
}
