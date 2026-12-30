package meilisearch

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	meilisearch "github.com/meilisearch/meilisearch-go"

	"github.com/tx7do/go-crud/meilisearch/query"
	"github.com/tx7do/go-crud/viewer"
)

func TestInjectTenantFilterIntoBuilder_Scoped(t *testing.T) {
	// 租户业务视图：注入 tenant_id = 7（与已有条件 AND 合并）
	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "open")
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](fcCtx7, qb))
	assert.Equal(t, "status = 'open' AND tenant_id = 7", qb.BuildFilter())

	// 空条件：仅租户谓词
	qb = query.NewQueryBuilder()
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](fcCtx7, qb))
	assert.Equal(t, "tenant_id = 7", qb.BuildFilter())
}

func TestInjectTenantFilterIntoBuilder_PlatformPass(t *testing.T) {
	// 平台视图：不注入
	qb := query.NewQueryBuilder()
	qb.SetEqual("status", "open")
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](fcCtxPlatform, qb))
	assert.Equal(t, "status = 'open'", qb.BuildFilter())

	// 系统视图：不注入
	sysCtx := viewer.WithContext(context.Background(), testEnforceViewer{tid: 0, system: true})
	qb = query.NewQueryBuilder()
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](sysCtx, qb))
	assert.Equal(t, "", qb.BuildFilter())
}

func TestInjectTenantFilterIntoBuilder_FailClosed(t *testing.T) {
	// 缺 ViewerContext → fail-closed
	qb := query.NewQueryBuilder()
	err := InjectTenantFilterIntoBuilder[tEntity](context.Background(), qb)
	assert.ErrorIs(t, err, viewer.ErrMissingViewer)
}

func TestInjectTenantFilterIntoBuilder_NonScopedSkip(t *testing.T) {
	// 非 tenant-scoped 实体：跳过注入（含缺 ViewerContext 也不报错）
	qb := query.NewQueryBuilder()
	require.NoError(t, InjectTenantFilterIntoBuilder[tPlainEntity](context.Background(), qb))
	assert.Equal(t, "", qb.BuildFilter())

	qb = query.NewQueryBuilder()
	qb.SetEqual("status", "open")
	require.NoError(t, InjectTenantFilterIntoBuilder[tPlainEntity](fcCtx7, qb))
	assert.Equal(t, "status = 'open'", qb.BuildFilter())
}

func TestInjectTenantFilterIntoBuilder_NilBuilder(t *testing.T) {
	require.NoError(t, InjectTenantFilterIntoBuilder[tEntity](fcCtx7, nil))
}

func TestVerifyTenantOnHit(t *testing.T) {
	hit := func(tid any) meilisearch.Hit {
		raw, err := json.Marshal(tid)
		require.NoError(t, err)
		return meilisearch.Hit{"tenant_id": json.RawMessage(raw), "id": json.RawMessage(`1`)}
	}

	// 租户一致 → 放行
	assert.NoError(t, verifyTenantOnHit[tEntity](fcCtx7, hit(7)))

	// 租户不一致 → errTenantMismatch（对外折叠 ErrDocumentNotFound）
	err := verifyTenantOnHit[tEntity](fcCtx7, hit(9))
	assert.ErrorIs(t, err, errTenantMismatch)

	// 无 tenant_id 字段 / 负值 → 视为无租户标识 → mismatch
	assert.ErrorIs(t, verifyTenantOnHit[tEntity](fcCtx7, meilisearch.Hit{"id": json.RawMessage(`1`)}), errTenantMismatch)
	assert.ErrorIs(t, verifyTenantOnHit[tEntity](fcCtx7, hit(-3)), errTenantMismatch)
	// 类型不符 → mismatch
	assert.ErrorIs(t, verifyTenantOnHit[tEntity](fcCtx7, hit("7")), errTenantMismatch)

	// 平台视图 → 放行
	assert.NoError(t, verifyTenantOnHit[tEntity](fcCtxPlatform, hit(9)))

	// 缺 ViewerContext → fail-closed
	assert.ErrorIs(t, verifyTenantOnHit[tEntity](context.Background(), hit(7)), viewer.ErrMissingViewer)

	// 非 scoped 实体 → 放行
	assert.NoError(t, verifyTenantOnHit[tPlainEntity](context.Background(), hit(9)))
}

func TestVerifyTenantOnInstance(t *testing.T) {
	ent := &tEntity{ID: 1, Title: "a"}
	ent.SetTenantID(7)
	assert.NoError(t, verifyTenantOnInstance[tEntity](fcCtx7, ent))

	ent.SetTenantID(9)
	assert.ErrorIs(t, verifyTenantOnInstance[tEntity](fcCtx7, ent), errTenantMismatch)

	// 平台视图放行
	assert.NoError(t, verifyTenantOnInstance[tEntity](fcCtxPlatform, ent))

	// 缺 ViewerContext fail-closed
	assert.ErrorIs(t, verifyTenantOnInstance[tEntity](context.Background(), ent), viewer.ErrMissingViewer)

	// 非 scoped 实体放行
	plain := &tPlainEntity{ID: 1}
	assert.NoError(t, verifyTenantOnInstance[tPlainEntity](fcCtx7, plain))
}
